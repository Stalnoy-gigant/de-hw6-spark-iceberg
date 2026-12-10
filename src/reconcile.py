"""Independent verification with the historical HW3 DuckDB rules and saved CSVs."""

import duckdb

from lake import GOLD
from pipeline import NAME_RE, ROLE, SKILL_RE, write_csv


def reconcile(spark, previous, artifacts, results, quality):
    con = duckdb.connect(config={"threads": 4})
    try:
        return compare(con, spark, previous, artifacts, results, quality)
    finally:
        con.close()


def compare(con, spark, previous, artifacts, results, quality):
    # This is the HW3 DuckDB calculation over its archived JSONL, using local file IO.
    # The JOIN expressions intentionally mirror hw3/src/duck.py and hw3/src/analysis.py.
    con.execute(r"""
        CREATE TEMP TABLE v AS
        SELECT vacancy_id, list_sort(list_distinct(list_transform(skills, x -> lower(x)))) AS sk,
               CASE WHEN net BETWEEN 15000 AND 1000000 THEN net END AS salary
        FROM (
            SELECT vacancy_id, skills,
                   CASE WHEN currency = 'RUR' THEN
                       CASE WHEN gross = 'true' THEN 0.87 ELSE 1.0 END
                       * coalesce((try_cast(salary_from AS DOUBLE) + try_cast(salary_to AS DOUBLE)) / 2,
                                  try_cast(salary_from AS DOUBLE), try_cast(salary_to AS DOUBLE))
                   END AS net
            FROM read_json(?, format='newline_delimited', columns={
                 vacancy_id:'VARCHAR', name:'VARCHAR', role:'VARCHAR', skills:'VARCHAR[]',
                 salary_from:'VARCHAR', salary_to:'VARCHAR', currency:'VARCHAR', gross:'VARCHAR'})
            WHERE role = ? AND (regexp_matches(name, ?, 'i')
                  OR len(list_filter(skills, x -> regexp_matches(x, ?, 'i'))) > 0)
        )
    """, [str(previous), ROLE, NAME_RE.removeprefix("(?iu)"), SKILL_RE.removeprefix("(?iu)")])
    con.execute("CREATE TEMP TABLE s AS SELECT vacancy_id, unnest(sk) AS skill, salary FROM v")
    con.execute("""
        CREATE TEMP TABLE hw3 AS
        WITH stacks AS (
            SELECT 1 AS k, a.skill AS stack, a.salary FROM s a
            UNION ALL
            SELECT 2, a.skill || ' | ' || b.skill, a.salary
            FROM s a JOIN s b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
            UNION ALL
            SELECT 3, a.skill || ' | ' || b.skill || ' | ' || c.skill, a.salary
            FROM s a JOIN s b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
                     JOIN s c ON b.vacancy_id = c.vacancy_id AND b.skill < c.skill
        )
        SELECT k, stack, count(*) AS vacancies, count(salary) AS with_salary,
               CASE WHEN count(salary) >= 30 THEN median(salary) END AS median_salary
        FROM stacks GROUP BY k, stack
    """)
    con.register("spark_gold", spark.sql(f"""
        SELECT stack_size AS k, concat_ws(' | ', skills) AS stack, vacancies, with_salary, median_salary
        FROM lake.{GOLD}
    """).toArrow())
    details = con.execute("""
        SELECT coalesce(s.k, h.k) AS k, count(*) AS stacks,
               count(*) FILTER (WHERE s.vacancies IS DISTINCT FROM h.vacancies) AS frequency_diff,
               count(*) FILTER (WHERE s.with_salary IS DISTINCT FROM h.with_salary) AS salaried_diff,
               count(*) FILTER (
                   WHERE (s.median_salary IS NULL) <> (h.median_salary IS NULL)
                          OR abs(s.median_salary - h.median_salary) > 0.001
               ) AS median_diff
        FROM spark_gold s FULL JOIN hw3 h USING (k, stack)
        GROUP BY 1 ORDER BY 1
    """).fetchall()

    exported = {}
    for key, name, old_query in (
        ("pairs_frequency", "hw3_mr_k2.csv", "SELECT stack AS skills, vacancies AS count FROM hw3 WHERE k=2"),
        ("pairs_salary", "salary_pairs_all.csv", "SELECT stack AS combo, with_salary AS n, round(median_salary, 3) AS med FROM hw3 WHERE k=2 AND median_salary IS NOT NULL"),
        ("triples_salary", "salary_triples_all.csv", "SELECT stack AS combo, with_salary AS n, round(median_salary, 3) AS med FROM hw3 WHERE k=3 AND median_salary IS NOT NULL"),
        ("overall", "overall.csv", "SELECT count(*) AS vacancies, count(salary) AS with_salary, count(*) FILTER (WHERE len(sk) > 0) AS with_skills, median(salary) AS median_salary, quantile_cont(salary, 0.25) AS p25, quantile_cont(salary, 0.75) AS p75 FROM v"),
    ):
        read = "read_csv(?, header=true)"
        columns = "combo, n, round(med_with, 3)" if key.endswith("_salary") else "*"
        published = f"SELECT {columns} FROM {read}"
        delta = con.execute(f"""
            WITH published AS ({published}), replay AS ({old_query})
            SELECT (SELECT count(*) FROM published) AS rows,
                   (SELECT count(*) FROM ((SELECT * FROM published EXCEPT ALL SELECT * FROM replay)
                                        UNION ALL
                                        (SELECT * FROM replay EXCEPT ALL SELECT * FROM published))) AS diffs
        """, [str(artifacts / name)]).fetchone()
        exported[key] = {"rows": delta[0], "differences": delta[1]}

    rows = con.execute("""
        WITH earlier AS (
            SELECT *, row_number() OVER (PARTITION BY k ORDER BY vacancies DESC, stack) AS rank
            FROM hw3
        ), current AS (
            SELECT *, row_number() OVER (PARTITION BY k ORDER BY vacancies DESC, stack) AS rank
            FROM spark_gold
        )
        SELECT c.k, c.rank, c.stack, c.vacancies, h.vacancies, c.with_salary, h.with_salary,
               c.median_salary, CAST(round(h.median_salary, 3) AS DECIMAL(14,3)), h.stack
        FROM current c JOIN earlier h USING (k, rank)
        WHERE c.rank <= 10
        ORDER BY c.k, c.rank
    """).fetchall()
    write_csv(results / "top10_hw3.csv", [
        "stack_size", "rank", "stack", "vacancies_spark", "vacancies_hw3", "with_salary_spark",
        "with_salary_hw3", "median_spark", "median_hw3", "stack_hw3",
    ], rows)
    mismatched_ranks = sum(r[2] != r[-1] or r[3] != r[4] or r[5] != r[6] or r[7] != r[8] for r in rows)
    earlier_overall = con.execute("SELECT count(*), count(salary), median(salary) FROM v").fetchone()
    observed = (quality["silver_rows"], quality["with_salary"], quality["overall_median"])
    verification = {
        "top10_rows": len(rows), "top10_differences": mismatched_ranks,
        "overall_silver_matches": observed == earlier_overall,
        "by_size": [dict(zip(("stack_size", "stacks", "frequency_diff", "salaried_diff", "median_diff"), row))
                    for row in details],
        "saved_hw3_exports": exported,
    }
    print(f"Сверка с ДЗ 3: {verification}", flush=True)
    if (mismatched_ranks or len(rows) != 30 or observed != earlier_overall
            or any(any(row[2:]) for row in details)
            or any(item["differences"] for item in exported.values())):
        differences = con.execute("""
            SELECT k, stack, s.with_salary, h.with_salary, s.median_salary, h.median_salary
            FROM spark_gold s FULL JOIN hw3 h USING (k, stack)
            WHERE s.vacancies IS DISTINCT FROM h.vacancies
               OR s.with_salary IS DISTINCT FROM h.with_salary
               OR (s.median_salary IS NULL) <> (h.median_salary IS NULL)
               OR abs(s.median_salary - h.median_salary) > 0.001
            ORDER BY k, stack LIMIT 10
        """).fetchall()
        print(f"Первые расхождения: {differences}", flush=True)
        raise ValueError("HW3 reconciliation found differences; inspect the printed metrics and top10_hw3.csv")
    return verification
