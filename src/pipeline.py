"""Run Bronze → Silver → Gold and publish the two Iceberg versions."""

import argparse
import csv
import json
from decimal import Decimal
from pathlib import Path

from pyspark.sql import functions as F

from lake import BRONZE, GOLD, ROOT, SILVER, TAG, catalog, create_from_arrow, load_bronze, spark_session

ROLE = "Программист, разработчик"
NAME_RE = r"(?iu)(^|[^a-zа-я0-9])1\s?[сc]($|[^a-zа-я])"
SKILL_RE = r"(?iu)^1\s?[сc]"
SALARY_MIN, SALARY_MAX = 15_000, 1_000_000
THRESHOLD_OLD, THRESHOLD_NEW = 30, 10


def scrub(frame):
    skills = F.transform(F.split("key_skills", ";"), lambda skill: F.regexp_replace(skill, r"(?U)^\s+|\s+$", ""))
    segment = (
        frame.withColumn("split_skills", skills)
        .where((F.col("role") == ROLE) & (
            F.col("name").rlike(NAME_RE) | F.exists("split_skills", lambda skill: skill.rlike(SKILL_RE))
        ))
    )
    typed = (
        segment.withColumn("id", F.expr("try_cast(vacancy_id AS BIGINT)"))
        .withColumn("employer_id", F.expr("try_cast(nullif(employer_id, '') AS BIGINT)"))
        .withColumn("snapshot_date", F.expr("try_cast(snapshot_date AS DATE)"))
        .withColumn("published_at", F.expr("try_cast(published_at AS DATE)"))
        .withColumn("salary_from_num", F.expr("try_cast(nullif(salary_from, '') AS DECIMAL(14, 2))"))
        .withColumn("salary_to_num", F.expr("try_cast(nullif(salary_to, '') AS DECIMAL(14, 2))"))
        .withColumn("gross_flag", F.expr("try_cast(nullif(gross, '') AS BOOLEAN)"))
        .withColumn("skills", F.array_sort(F.array_distinct(F.transform(
            F.filter("split_skills", lambda skill: skill != ""), lambda skill: F.lower(skill),
        ))))
    )
    lo, hi = F.col("salary_from_num"), F.col("salary_to_num")
    gross = F.col("gross_flag")
    has_raw_salary = (F.col("salary_from") != "") | (F.col("salary_to") != "")
    midpoint = F.coalesce((lo + hi) / 2, lo, hi)
    # Keep fractional kopecks until aggregation, as did the HW3 DuckDB calculation.
    net = midpoint * F.when(gross, F.lit(Decimal("0.87"))).otherwise(F.lit(Decimal("1.00")))
    typed = typed.withColumn("net_candidate", net.cast("decimal(17,5)"))
    checks = {
        # Empty titles/regions or non-positive/invalid IDs make a vacancy unusable downstream.
        "required_fields": (F.col("id") > 0) & (F.trim("name") != "") & (F.trim("area") != ""),
        # Invalid or future publication dates cannot be assigned to a trustworthy monthly partition.
        "publication_date": F.col("published_at").between(F.lit("2000-01-01").cast("date"), F.current_date()),
        # Lost/repeated/empty skill tokens would undercount or inflate the number of combinations.
        # An empty list is a valid representation of a vacancy without listed skills.
        "normalized_skills": F.col("skills").isNotNull()
        & ~F.exists("skills", lambda skill: (skill == "") | (skill != F.lower(skill))
                   | (skill != F.regexp_replace(skill, r"(?U)^\s+|\s+$", "")))
        & (F.size("skills") == F.size(F.array_distinct("skills"))),
        # An amount must parse if the source provided it; reversed intervals and nonpositive bounds are errors.
        "salary_bounds": ((F.col("salary_from") == "") | (lo > 0))
        & ((F.col("salary_to") == "") | (hi > 0))
        & (lo.isNull() | hi.isNull() | (lo <= hi)),
        # Exclude foreign/unknown currencies and unparseable nonempty tax flags.
        # An empty flag uses the documented HW3 fallback, which leaves the amount unchanged.
        "salary_currency_and_tax": ~has_raw_salary | (
            (F.col("currency") == "RUR") & ((F.col("gross") == "") | gross.isNotNull())
        ),
        # Catch tiny numbers and unusually high amounts after tax, with the same limits as in HW3.
        "salary_net_range": ~has_raw_salary | (F.col("currency") != "RUR")
        | F.col("net_candidate").between(SALARY_MIN, SALARY_MAX),
    }
    typed = typed.withColumns({
        # An extract timestamp can precede the final publication date in this source.
        # Count the discrepancy separately because it does not make the publication date invalid.
        "after_snapshot_date": F.col("published_at") > F.col("snapshot_date"),
        "rur_salary_missing_gross": has_raw_salary & (F.col("currency") == "RUR") & (F.col("gross") == ""),
    })
    return typed.withColumns({name: F.coalesce(rule, F.lit(False)) for name, rule in checks.items()}), list(checks)


def build_silver(spark, cat, bronze_count):
    source = spark.table(f"lake.{BRONZE}")
    if source.count() != bronze_count:
        raise ValueError("Spark Bronze count differs from the CSV load")
    checked, checks = scrub(source)
    checked = checked.cache()
    try:
        summary = checked.agg(
            F.count("*").alias("segment_rows"),
            F.count_if("after_snapshot_date").alias("after_snapshot_date"),
            F.count_if("rur_salary_missing_gross").alias("rur_salary_missing_gross"),
            *[F.count_if(~F.col(check)).alias(check) for check in checks],
        ).first().asDict()
        structural = F.col("required_fields") & F.col("publication_date") & F.col("normalized_skills")
        salary_ok = F.col("salary_bounds") & F.col("salary_currency_and_tax") & F.col("salary_net_range")
        cleaned = (
            checked.where(structural)
            .withColumn("salary_net", F.when(salary_ok, F.col("net_candidate")))
            .drop("vacancy_id", "gross", "salary_from", "salary_to", "split_skills", "net_candidate",
                  "after_snapshot_date", "rur_salary_missing_gross", *checks)
            .withColumnRenamed("id", "vacancy_id")
            .withColumnRenamed("gross_flag", "gross")
            .withColumnRenamed("salary_from_num", "salary_from")
            .withColumnRenamed("salary_to_num", "salary_to")
        )
        # A repeated ID would count the same vacancy more than once in each of its stacks.
        duplicates = cleaned.groupBy("vacancy_id").count().where(F.col("count") > 1).count()
        if duplicates:
            raise ValueError(f"{duplicates} duplicate vacancy IDs in Silver candidates")
        monthly = cleaned.groupBy(F.trunc("published_at", "month").alias("month")).count().orderBy("month")
        summary["monthly_rows"] = {str(row.month): row["count"] for row in monthly.collect()}
        summary["duplicate_ids"] = duplicates
        summary["empty_skill_lists"] = cleaned.where(F.size("skills") == 0).count()
        summary["silver_rows"] = sum(summary["monthly_rows"].values())
        summary["with_salary"] = cleaned.where(F.col("salary_net").isNotNull()).count()
        summary["overall_median"] = cleaned.select(F.median("salary_net")).first()[0]
        arrow = cleaned.toArrow()
        silver = create_from_arrow(cat, SILVER, arrow, month_column="published_at")
        silver.append(arrow)
        return summary
    finally:
        checked.unpersist()


def stack_aggregates(spark):
    # Successive posexplode calls use strictly increasing indices in the sorted,
    # deduplicated skill list. Each unordered stack occurs exactly once per vacancy.
    source = spark.table(f"lake.{SILVER}").select("skills", "salary_net")
    singles = source.select("*", F.posexplode("skills").alias("i", "a"))
    pairs = (
        singles.select("*", F.posexplode("skills").alias("j", "b"))
        .where(F.col("i") < F.col("j"))
    )
    triples = (
        pairs.select("*", F.posexplode("skills").alias("k", "c"))
        .where(F.col("j") < F.col("k"))
    )
    def stack(frame, *skills):
        return frame.select(F.lit(len(skills)).alias("stack_size"), F.array(*skills).alias("skills"), "salary_net")

    stacks = stack(singles, "a").union(stack(pairs, "a", "b")).union(stack(triples, "a", "b", "c"))
    return stacks.groupBy("stack_size", "skills").agg(
        F.count("*").alias("vacancies"),
        F.count("salary_net").alias("with_salary"),
        F.median("salary_net").cast("decimal(14,3)").alias("median_unmasked"),
    )


def gold_version(aggregates, threshold):
    return aggregates.select(
        "stack_size", "skills", "vacancies", "with_salary",
        F.when(F.col("with_salary") >= threshold, F.col("median_unmasked")).alias("median_salary"),
    )


def write_csv(path, header, rows):
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def run(source, previous, artifacts, master, results):
    cat = catalog(create=True)
    if any(cat.table_exists(table) for table in (BRONZE, SILVER, GOLD)):
        raise ValueError("Use a new warehouse for a complete run. Use inspect.py to read existing versions.")
    for layer in ("bronze", "silver", "gold"):
        cat.create_namespace_if_not_exists(layer)
    results.mkdir(parents=True, exist_ok=True)
    bronze_count = load_bronze(cat, source)
    print(f"Bronze: {bronze_count:,} строк, {len(cat.load_table(BRONZE).schema().fields)} строковых полей", flush=True)

    spark = spark_session(master)
    try:
        quality = build_silver(spark, cat, bronze_count)
        print(f"Silver: {json.dumps(quality, ensure_ascii=False)}", flush=True)
        aggregates = stack_aggregates(spark).cache()
        try:
            old = gold_version(aggregates, THRESHOLD_OLD).toArrow()
            gold = create_from_arrow(cat, GOLD, old)
            gold.append(old, snapshot_properties={"min-salaried-vacancies": str(THRESHOLD_OLD)})
            # The HW3 tag is applied only after the old version has been verified.
            from reconcile import reconcile
            verification = reconcile(spark, previous, artifacts, results, quality)
            gold.manage_snapshots().create_tag(gold.current_snapshot().snapshot_id, TAG).commit()
            print(f"Gold: метка {TAG}, snapshot {gold.current_snapshot().snapshot_id}", flush=True)
            new = gold_version(aggregates, THRESHOLD_NEW).toArrow()
            gold.overwrite(new, snapshot_properties={"min-salaried-vacancies": str(THRESHOLD_NEW)})
        finally:
            aggregates.unpersist()

        from verify_lake import inspect
        versions = inspect(spark, cat, results)
        summary = {
            "bronze_rows": bronze_count, "quality": quality,
            "reconciliation": verification, "versions": versions,
        }
        (results / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    finally:
        spark.stop()


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("csv", type=Path)
    cli.add_argument("--hw3-jsonl", type=Path, default=ROOT.parent / "hw3/data/vacancies.jsonl")
    cli.add_argument("--hw3-results", type=Path, default=ROOT / "reference")
    cli.add_argument("--master", default="local[4]")
    cli.add_argument("--results", type=Path, default=ROOT / "results")
    args = cli.parse_args()
    run(args.csv, args.hw3_jsonl, args.hw3_results, args.master, args.results)
