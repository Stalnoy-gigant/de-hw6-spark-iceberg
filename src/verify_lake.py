"""Inspect Silver partitions and compare Gold snapshots by querying Iceberg in Spark SQL."""

import argparse
import json
from pathlib import Path

from lake import GOLD, ROOT, SILVER, TAG, catalog, spark_session


def inspect(spark, cat, results):
    from pipeline import write_csv

    results.mkdir(parents=True, exist_ok=True)
    silver, gold = f"lake.{SILVER}", f"lake.{GOLD}"
    partitions = spark.sql(f"""
        SELECT CAST(add_months(DATE '1970-01-01', partition.published_month) AS STRING) AS month,
               file_count, record_count
        FROM {silver}.partitions ORDER BY month
    """).collect()
    write_csv(results / "silver_partitions.csv", ["month", "files", "rows"], partitions)
    spark.sql(f"SELECT file_format, count(*) AS files FROM {silver}.files GROUP BY file_format").show()
    print("Месячные партиции Silver:", [(row.month, row.record_count) for row in partitions], flush=True)

    snapshots = spark.sql(f"""
        SELECT date_format(committed_at, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'") AS committed_at_utc,
               snapshot_id, parent_id, operation,
               summary['min-salaried-vacancies'] AS min_with_salary
        FROM {gold}.snapshots ORDER BY committed_at, snapshot_id
    """)
    references = spark.sql(f"SELECT name, type, snapshot_id FROM {gold}.refs ORDER BY name")
    snapshots.show(truncate=False)
    references.show(truncate=False)
    history = [
        {"committed_at_utc": row.committed_at_utc, "snapshot_id": str(row.snapshot_id),
         "parent_id": str(row.parent_id) if row.parent_id is not None else None,
         "operation": row.operation, "min_with_salary": row.min_with_salary}
        for row in snapshots.collect()
    ]
    refs = {row.name: str(row.snapshot_id) for row in references.collect()}
    write_csv(results / "gold_snapshots.csv", list(history[0]), [row.values() for row in history])
    write_csv(results / "gold_refs.csv", ["name", "snapshot_id"], refs.items())

    # This SQL resolves the tag from the shared catalog. Both reads use Iceberg snapshots.
    spark.sql(f"SELECT * FROM {gold} VERSION AS OF '{TAG}'").createOrReplaceTempView("gold_previous")
    spark.sql(f"SELECT * FROM {gold}").createOrReplaceTempView("gold_current")
    spark.sql("""
        SELECT coalesce(old.stack_size, new.stack_size) AS stack_size,
               coalesce(old.skills, new.skills) AS skills, old.vacancies AS old_vacancies,
               new.vacancies AS new_vacancies, old.with_salary AS old_with_salary, new.with_salary AS new_with_salary,
               old.median_salary AS old_median, new.median_salary AS new_median
        FROM gold_previous old FULL JOIN gold_current new USING (stack_size, skills)
    """).createOrReplaceTempView("gold_diff")
    comparison = spark.sql("""
        SELECT stack_size, count(*) AS stacks,
               count(old_median) AS medians_30, count(new_median) AS medians_10,
               count_if(old_median IS NULL AND new_median IS NOT NULL) AS newly_visible,
               count_if(old_median IS NOT NULL AND NOT (new_median <=> old_median)) AS changed_existing,
               count_if(NOT (old_vacancies <=> new_vacancies) OR NOT (old_with_salary <=> new_with_salary))
                   AS changed_counts,
               count_if((old_median IS NOT NULL) <> (old_with_salary >= 30)
                        OR (new_median IS NOT NULL) <> (new_with_salary >= 10)) AS bad_threshold
        FROM gold_diff GROUP BY stack_size ORDER BY stack_size
    """)
    comparison.show(truncate=False)
    compared = [row.asDict() for row in comparison.collect()]
    write_csv(results / "gold_comparison.csv", list(compared[0]), [row.values() for row in compared])
    if [r["stack_size"] for r in compared] != [1, 2, 3] or any(
        r["changed_existing"] or r["changed_counts"] or r["bad_threshold"] for r in compared
    ):
        raise ValueError("Gold snapshot comparison failed")

    examples = spark.sql("""
        SELECT stack_size, stack, new_vacancies, new_with_salary, old_median, new_median
        FROM (SELECT *, concat_ws(' | ', skills) AS stack,
                     row_number() OVER (
                         PARTITION BY stack_size ORDER BY new_with_salary DESC, concat_ws(' | ', skills)
                     ) AS rank
              FROM gold_diff WHERE old_median IS NULL AND new_median IS NOT NULL)
        WHERE rank <= 3 ORDER BY stack_size, rank
    """)
    examples.show(truncate=False)
    write_csv(results / "new_medians_examples.csv", examples.columns, examples.collect())
    deltas = spark.sql("""
        SELECT stack_size, concat_ws(' | ', skills) AS stack, new_vacancies AS vacancies,
               new_with_salary AS with_salary, new_median AS median_salary
        FROM gold_diff WHERE old_median IS NULL AND new_median IS NOT NULL ORDER BY stack_size, stack
    """)
    write_csv(results / "new_medians.csv", deltas.columns, deltas.toLocalIterator())
    py_gold = cat.load_table(GOLD)
    tagged = py_gold.snapshot_by_name(TAG)
    tagged_count = py_gold.scan(snapshot_id=tagged.snapshot_id).count()
    current_count = py_gold.scan().count()
    expected = sum(row["stacks"] for row in compared)
    if (str(tagged.snapshot_id) != refs[TAG]
            or str(py_gold.current_snapshot().snapshot_id) != refs["main"]
            or tagged_count != expected or current_count != expected):
        raise ValueError("PyIceberg and Spark SQL see different versions")
    print(f"PyIceberg: tag {TAG} = {tagged_count:,}; main = {current_count:,} строк", flush=True)
    return {"snapshots": history, "refs": refs, "by_size": compared,
            "silver_partitions": [row.asDict() for row in partitions]}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--master", default="local[4]")
    cli.add_argument("--results", type=Path, default=ROOT / "results")
    args = cli.parse_args()
    cat = catalog()
    session = spark_session(args.master)
    try:
        print(json.dumps(inspect(session, cat, args.results), ensure_ascii=False, indent=2))
    finally:
        session.stop()
