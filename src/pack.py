"""Package Silver, both Gold snapshots and the SQLite catalog for submission."""

import sqlite3
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory

from lake import GOLD, ROOT, SILVER, WAREHOUSE, catalog

ARCHIVE = ROOT / "silver-gold-iceberg.tar.gz"


def pack():
    if WAREHOUSE != Path("/tmp/de-hw6-iceberg-1c"):
        raise ValueError("Package the warehouse mounted at /tmp/de-hw6-iceberg-1c (the archive's file URI)")
    cat = catalog()
    if not all(cat.table_exists(identifier) for identifier in (SILVER, GOLD)):
        raise ValueError("Run the calculation before packaging the warehouse")
    with TemporaryDirectory(dir=ROOT) as tmp:
        sqlite_copy = Path(tmp) / "catalog.sqlite"
        with sqlite3.connect(f"{(WAREHOUSE / 'catalog.sqlite').as_uri()}?mode=ro", uri=True) as live:
            with sqlite3.connect(sqlite_copy) as copy:
                live.backup(copy)
                copy.execute("DELETE FROM iceberg_tables WHERE table_namespace = 'bronze'")
                copy.execute("DELETE FROM iceberg_namespace_properties WHERE namespace = 'bronze'")
        temp_archive = Path(tmp) / ARCHIVE.name
        with tarfile.open(temp_archive, "w:gz", compresslevel=3) as archive:
            archive.add(sqlite_copy, arcname="catalog.sqlite")
            for layer in ("silver", "gold"):
                archive.add(WAREHOUSE / layer, arcname=layer)
        # Keep the completed archive in the project so it can travel with the code.
        temp_archive.replace(ARCHIVE)
    print(f"{ARCHIVE.name}: {ARCHIVE.stat().st_size:,} bytes")


if __name__ == "__main__":
    pack()
