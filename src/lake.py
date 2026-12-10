"""SQLite catalog and the local Iceberg warehouse shared by PyIceberg and Spark."""

import csv
import os
import sys
from itertools import islice
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import MonthTransform
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
# Iceberg embeds file URIs in metadata and manifests. The default mount gives the
# submitted archive a stable URI on another machine even when extracted elsewhere.
WAREHOUSE = Path(os.environ.get("HW6_WAREHOUSE", "/tmp/de-hw6-iceberg-1c"))
NAME = "lake"
BRONZE = "bronze.vacancies"
SILVER = "silver.vacancies_1c"
GOLD = "gold.skill_stacks"
TAG = "hw3"


def catalog(create=False):
    if not WAREHOUSE.is_absolute():
        raise ValueError("HW6_WAREHOUSE must be an absolute path")
    if create and WAREHOUSE == Path("/tmp/de-hw6-iceberg-1c"):
        local = ROOT / "lake"
        local.mkdir(exist_ok=True)
        if not os.path.lexists(WAREHOUSE):
            WAREHOUSE.symlink_to(local, target_is_directory=True)
        if not WAREHOUSE.is_dir() or not WAREHOUSE.samefile(local):
            raise ValueError(f"{WAREHOUSE} already points to another warehouse")
    if create:
        WAREHOUSE.mkdir(parents=True, exist_ok=True)
    elif not (WAREHOUSE / "catalog.sqlite").is_file():
        raise FileNotFoundError(f"No catalog at {WAREHOUSE / 'catalog.sqlite'}")
    return load_catalog(
        NAME, type="sql", uri=f"sqlite:///{WAREHOUSE / 'catalog.sqlite'}",
        warehouse=WAREHOUSE.as_uri(),
    )


def spark_session(master):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    java = ROOT / ".runtime/jdk/Contents/Home"
    if java.is_dir():
        os.environ.setdefault("JAVA_HOME", str(java))
    jars = [ROOT / ".runtime/jars" / jar for jar in (
        "iceberg-spark-runtime-4.0_2.13-1.10.1.jar", "sqlite-jdbc-3.49.1.0.jar",
    )]
    if missing := [jar.name for jar in jars if not jar.is_file()]:
        raise FileNotFoundError(f"Run ./fetch-jars.sh first. Missing: {', '.join(missing)}")
    prefix = f"spark.sql.catalog.{NAME}"
    return (
        SparkSession.builder.master(master).appName("de-hw6-iceberg")
        .config("spark.jars", ",".join(jar.as_uri() for jar in jars))
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{prefix}.type", "jdbc")
        .config(f"{prefix}.uri", f"jdbc:sqlite:{WAREHOUSE / 'catalog.sqlite'}")
        .config(f"{prefix}.warehouse", WAREHOUSE.as_uri())
        .config(f"{prefix}.jdbc.init-catalog-tables", "false")
        .config(f"{prefix}.cache-enabled", "false")
        .getOrCreate()
    )


def load_bronze(cat, source):
    csv.field_size_limit(sys.maxsize)
    with source.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, strict=True)
        if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
            raise ValueError("Invalid CSV header")
        schema = pa.schema([pa.field(name, pa.string()) for name in reader.fieldnames])
        table = cat.create_table(BRONZE, schema, properties={"write.format.default": "parquet"})
        total = 0
        with table.transaction() as tx:
            while rows := list(islice(reader, 8_000)):
                if any(None in row or None in row.values() for row in rows):
                    raise ValueError(f"CSV row has an unexpected number of columns near line {reader.line_num}")
                batch = pa.Table.from_pylist(rows, schema=schema)
                tx.append(batch)
                total += len(batch)
        return total


def create_from_arrow(cat, identifier, data, month_column=None):
    table = cat.create_table(identifier, data.schema, properties={"write.format.default": "parquet"})
    if month_column:
        table.update_spec().add_field(month_column, MonthTransform(), "published_month").commit()
    return table
