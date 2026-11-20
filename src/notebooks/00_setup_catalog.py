# Databricks notebook source
import sys
from pathlib import Path

REPO_ROOT = Path.cwd().parents[1]  
sys.path.insert(0, str(REPO_ROOT / "src"))
from riskradar.config import load_config, REQUIRED

dbutils.widgets.text("env", "dev")
for key in REQUIRED[1:]:
    dbutils.widgets.text(key, "")

cfg = load_config(REPO_ROOT, dbutils.widgets.get("env"),
                  {k: dbutils.widgets.get(k) for k in REQUIRED})
print(f"env={cfg.env} catalog={cfg.catalog}")

# COMMAND ----------

for name, container in [("el_landing", cfg.landing_container), ("el_lake", cfg.lake_container)]:
    spark.sql(f"""CREATE EXTERNAL LOCATION IF NOT EXISTS {name}
                  URL '{cfg.abfss(container)}'
                  WITH (STORAGE CREDENTIAL {cfg.storage_credential})""")

# COMMAND ----------

SCHEMAS = {
    "landing": "Volumes over ADF-delivered files",
    "bronze":  "Raw-as-string Delta tables + lineage columns",
    "silver":  "Cleaned, typed, conformed",
    "gold":    "Star schema + KPI tables for Power BI",
    "genai":   "PDF chunks, embeddings, AI outputs",
    "ops":     "Checkpoints, run log, data-quality results",
}

spark.sql(f"""CREATE CATALOG IF NOT EXISTS {cfg.catalog}
              MANAGED LOCATION '{cfg.abfss(cfg.lake_container, cfg.catalog)}'
              COMMENT 'EU Insurance Risk Radar ({cfg.env})'""")
for schema, comment in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{schema} COMMENT '{comment}'")

spark.sql(f"""CREATE EXTERNAL VOLUME IF NOT EXISTS {cfg.catalog}.landing.raw
              LOCATION '{cfg.abfss(cfg.landing_container, 'raw/')}'
              COMMENT 'Files exactly as ADF delivered them'""")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.catalog}.ops.checkpoints COMMENT 'Auto Loader state'")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {cfg.catalog}"))
display(dbutils.fs.ls(cfg.landing_volume))