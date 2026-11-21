"""Silver for EIOPA quarterly statistics (Doc 1 rules C1-C8, C13).

One row per template x country x quarter x segment x item, as published, plus:
  is_aggregate (EEA), is_header (section rows that never carry a value), is_ratio (never sum),
  value_quarter (S.05.01 year-to-date values de-cumulated to the single quarter).
"""
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from riskradar.config import Config
from riskradar.dq import Check, run_checks

# bronze table -> (template, segment column, item-name column)   rule C2: columns differ per file
SOURCES = {
    "eiopa_sq_balance_sheet": ("S.02.01", "undertaking_type", "item_name"),
    "eiopa_sq_own_funds": ("S.23.01", "undertaking_type", "item_name"),
    "eiopa_sq_premiums_claims_expenses": ("S.05.01", "business_type", "item"),
}
YTD_TEMPLATE = "S.05.01"

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  template          STRING NOT NULL COMMENT 'S.02.01 balance sheet, S.23.01 own funds, S.05.01 premiums/claims/expenses',
  item_code         STRING NOT NULL COMMENT 'EIOPA row code, e.g. R0500; only unique together with template (C3)',
  item_key          STRING COMMENT 'template|item_code - the join key for items (C3/C4)',
  item_name         STRING COMMENT 'Name as published (trimmed); never join on it (C4)',
  reporting_country STRING NOT NULL COMMENT 'Country as published (upper case), EEA = aggregate',
  is_aggregate      BOOLEAN COMMENT 'TRUE for EEA: never add it to the countries (C6)',
  reference_period  STRING NOT NULL COMMENT 'As published: 2026 Q2',
  quarter_end       DATE,
  year              INT,
  quarter           INT,
  segment           STRING NOT NULL COMMENT 'Undertaking type (S.02.01, S.23.01) or business type (S.05.01)',
  undertaking_type  STRING,
  business_type     STRING,
  value_text        STRING COMMENT 'Value exactly as published (empty = not published)',
  value             DECIMAL(20,6) COMMENT 'Published value; for S.05.01 this is year-to-date (C7)',
  value_quarter     DECIMAL(20,6) COMMENT 'S.05.01 only: the single quarter = YTD - previous quarter of the same year',
  is_ratio          BOOLEAN COMMENT 'Ratio rows (SCR/MCR ratios, combined/expense ratio): store, never sum (C8)',
  is_header         BOOLEAN COMMENT 'Item never carries a value in this template: a section heading (C5)',
  n_submissions     INT    COMMENT 'Number of undertakings reporting',
  extraction_date   DATE   COMMENT 'EIOPA extraction that last changed this row',
  source_table      STRING,
  _source_file      STRING,
  _ingest_date      DATE,
  _row_hash         STRING,
  _loaded_at        TIMESTAMP
)
CLUSTER BY AUTO
TBLPROPERTIES (delta.enableChangeDataFeed = true)
"""


def silver_table(cfg: Config) -> str:
    return f"{cfg.catalog}.silver.eiopa_sq_observation"


def _col(df: DataFrame, name: str):
    """Rule C2: find a column by name; bronze shortened long headers, so a unique prefix is accepted."""
    hits = [c for c in df.columns if c == name] or [c for c in df.columns if c.startswith(name)]
    if len(hits) != 1:
        raise ValueError(f"Expected exactly one column '{name}', found {hits} in {df.columns}")
    return F.col(hits[0])


def latest_delivery(spark: SparkSession, cfg: Config, name: str) -> DataFrame:
    """Every EIOPA file is a full re-extraction, so the newest delivery is the complete truth."""
    df = spark.table(f"{cfg.catalog}.bronze.{name}")
    newest = df.agg(F.max("_ingest_date")).first()[0]
    return df.where(F.col("_ingest_date") == newest)


def canonical(df: DataFrame, source_table: str) -> DataFrame:
    """Map one bronze table to the common schema (names, types, flags that need only one row)."""
    template, seg_col, name_col = SOURCES[source_table]
    period = F.trim(_col(df, "reference_period"))
    year = F.substring(period, 1, 4).try_cast("int")
    quarter = F.regexp_extract(period, r"Q([1-4])$", 1).try_cast("int")
    code = F.trim(_col(df, "item_code"))
    value_text = F.trim(_col(df, "value"))
    segment = F.trim(_col(df, seg_col))
    is_ratio = ((F.lit(template) == "S.23.01") & code.rlike(r"^R06[24]0")) | \
               ((F.lit(template) == "S.05.01") & code.isin("Z0001", "Z0002"))
    return df.select(
        F.lit(template).alias("template"),
        code.alias("item_code"),
        F.concat_ws("|", F.lit(template), code).alias("item_key"),
        F.trim(_col(df, name_col)).alias("item_name"),
        F.trim(_col(df, "reporting_country")).alias("reporting_country"),
        (F.trim(_col(df, "reporting_country")) == "EEA").alias("is_aggregate"),
        period.alias("reference_period"),
        F.last_day(F.make_date(year, quarter * 3, F.lit(1))).alias("quarter_end"),
        year.alias("year"),
        quarter.alias("quarter"),
        segment.alias("segment"),
        (segment if seg_col == "undertaking_type" else F.lit(None).cast("string")).alias("undertaking_type"),
        (segment if seg_col == "business_type" else F.lit(None).cast("string")).alias("business_type"),
        value_text.alias("value_text"),
        F.when(value_text != "", value_text.try_cast("decimal(20,6)")).alias("value"),
        is_ratio.alias("is_ratio"),
        _col(df, "number_of_submissions").try_cast("double").cast("int").alias("n_submissions"),
        F.try_to_timestamp(F.trim(_col(df, "date_of_extraction")), F.lit("yyyyMMdd")).cast("date")
         .alias("extraction_date"),
        F.lit(source_table).alias("source_table"),
        F.col("_source_file"),
        F.col("_ingest_date"),
    )


def add_derived(df: DataFrame) -> DataFrame:
    """Flags and values that need several rows: is_header (C5) and value_quarter (C7)."""
    has_value = F.max(F.col("value").isNotNull().cast("int")).over(Window.partitionBy("template", "item_code"))
    w = (Window.partitionBy("template", "reporting_country", "segment", "item_code", "year")
               .orderBy("quarter"))
    prev_value, prev_quarter = F.lag("value").over(w), F.lag("quarter").over(w)
    decum = (F.when(F.col("quarter") == 1, F.col("value"))
              .when(prev_quarter == F.col("quarter") - 1, F.col("value") - prev_value))   # gap -> NULL, never a guess
    value_quarter = F.when((F.col("template") == YTD_TEMPLATE) & ~F.col("is_ratio"), decum)
    out = (df.withColumn("is_header", has_value == 0)
             .withColumn("value_quarter", value_quarter.cast("decimal(20,6)")))
    business = ["item_name", "value_text", "value_quarter", "n_submissions", "is_header"]
    return (out.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*business)), 256))
               .withColumn("_loaded_at", F.current_timestamp()))


COLUMNS = ["template", "item_code", "item_key", "item_name", "reporting_country", "is_aggregate",
           "reference_period", "quarter_end", "year", "quarter", "segment", "undertaking_type", "business_type",
           "value_text", "value", "value_quarter", "is_ratio", "is_header", "n_submissions", "extraction_date",
           "source_table", "_source_file", "_ingest_date", "_row_hash", "_loaded_at"]


def build(spark: SparkSession, cfg: Config, tables=tuple(SOURCES)) -> DataFrame:
    """Silver-ready rows from the newest delivery of each EIOPA bronze table (nothing is written)."""
    parts = [canonical(latest_delivery(spark, cfg, t), t) for t in tables]
    df = parts[0]
    for p in parts[1:]:
        df = df.unionByName(p)
    return add_derived(df).select(*COLUMNS)


MERGE_SQL = """
MERGE INTO {target} AS t
USING {{source}} AS s
ON  t.template = s.template AND t.item_code = s.item_code AND t.reporting_country = s.reporting_country
AND t.reference_period = s.reference_period AND t.segment = s.segment
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.template IN ({templates}) THEN DELETE
"""


def merge(spark: SparkSession, cfg: Config, df: DataFrame) -> dict:
    """Full-snapshot sync per template: EIOPA re-extracts the whole history in every file."""
    target = silver_table(cfg)
    spark.sql(DDL.format(table=target))
    templates = ", ".join(f"'{v[0]}'" for v in SOURCES.values())
    return spark.sql(MERGE_SQL.format(target=target, templates=templates), source=df).first().asDict()


def checks() -> list[Check]:
    return [
        Check("grain_unique", "SELECT count(*) - count(DISTINCT template, item_code, reporting_country, "
                              "reference_period, segment) FROM {t}"),
        Check("all_templates_present", "SELECT 3 - count(DISTINCT template) FROM {t}"),
        Check("quarter_parsed", "SELECT count(*) FROM {t} WHERE quarter_end IS NULL"),
        Check("value_parsed", "SELECT count(*) FROM {t} WHERE value_text <> '' AND value IS NULL"),
        Check("encoding_clean", "SELECT count(*) FROM {t} WHERE item_name LIKE '%\u00c3%' "
                                "OR item_name LIKE '%\ufffd%'"),
        Check("ratios_never_decumulated", "SELECT count(*) FROM {t} WHERE is_ratio AND value_quarter IS NOT NULL"),
        Check("header_items_vs_doc1", "SELECT abs(count(DISTINCT item_key) - 13) FROM {t} WHERE is_header",
              0, "warn"),
        Check("direct_gwp_quarter_non_negative", "SELECT count(*) FROM {t} WHERE template = 'S.05.01' "
              "AND item_code = 'R0110' AND value_quarter < 0", 0, "warn"),
        Check("one_extraction_per_template", "SELECT max(n) - 1 FROM (SELECT template, "
              "count(DISTINCT extraction_date) AS n FROM {t} GROUP BY template)", 0, "warn"),
    ]


def run(spark: SparkSession, cfg: Config) -> dict:
    counts = merge(spark, cfg, build(spark, cfg))
    run_checks(spark, cfg, silver_table(cfg), checks())
    return counts