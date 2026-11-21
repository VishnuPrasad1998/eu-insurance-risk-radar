"""Data quality checks: each check is one SQL query returning one number, compared with a limit.

Results are appended to <catalog>.ops.dq_results, so every run leaves an audit trail.
Checks with severity "error" stop the task; "warn" checks are only recorded.
"""
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from riskradar.config import Config

DQ_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  run_at TIMESTAMP COMMENT 'When the checks ran (UTC)',
  table_name STRING COMMENT 'Table that was checked',
  check_name STRING,
  severity STRING COMMENT 'error = stops the task, warn = recorded only',
  observed DOUBLE COMMENT 'Number returned by the check query',
  max_allowed DOUBLE,
  passed BOOLEAN,
  check_sql STRING
) TBLPROPERTIES (delta.enableChangeDataFeed = true)
"""


@dataclass(frozen=True)
class Check:
    name: str
    sql: str              # must return exactly one number; may use {t} for the checked table
    max_allowed: float = 0
    severity: str = "error"


def run_checks(spark: SparkSession, cfg: Config, table: str, checks: list[Check]) -> list[dict]:
    """Run every check, store the results, raise if an error-severity check failed."""
    dq_table = f"{cfg.catalog}.ops.dq_results"
    spark.sql(DQ_DDL.format(table=dq_table))
    now = datetime.now(timezone.utc)
    results = []
    for c in checks:
        sql = c.sql.format(t=table)
        value = spark.sql(sql).first()[0]
        observed = float(value) if value is not None else None
        passed = observed is not None and observed <= c.max_allowed
        results.append(dict(run_at=now, table_name=table, check_name=c.name, severity=c.severity,
                            observed=observed, max_allowed=float(c.max_allowed), passed=passed, check_sql=sql))
    (spark.createDataFrame(results, schema=spark.table(dq_table).schema)
          .write.mode("append").saveAsTable(dq_table))
    failed = [r["check_name"] for r in results if not r["passed"] and r["severity"] == "error"]
    if failed:
        raise AssertionError(f"DQ failed on {table}: {failed} (details in {dq_table})")
    return results