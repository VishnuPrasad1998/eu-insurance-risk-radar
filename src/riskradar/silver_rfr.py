"""Silver for the EIOPA risk-free rate term structures (Doc 1 rules C9, C10).

Reads bronze.excel_cells (source eiopa_rfr), finds the header row by its 'Main menu' marker,
and reshapes the wide sheets (maturities down, 41 curves across) into two long tables:
  silver.rfr_curve        one row per reference month x curve type x curve x maturity (spot rate)
  silver.rfr_curve_param  one row per reference month x curve type x curve (UFR, LLP, alpha, ...)
Only the two labelled sheets are modelled; the unlabelled shock sheets stay in bronze (C10).
"""
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from riskradar.config import Config
from riskradar.dq import Check, run_checks

SHEETS = {"RFR_spot_no_VA": "spot_no_va", "RFR_spot_with_VA": "spot_with_va"}
MARKER = "Main menu"
PARAMS = {"Coupon_freq": "coupon_freq", "LLP": "llp", "Convergence": "convergence", "UFR": "ufr",
          "alpha": "alpha", "CRA": "cra", "VA": "va"}

CURVE_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  reference_date DATE   NOT NULL COMMENT 'Month-end the curves refer to (from the file name EIOPA_RFR_YYYYMMDD)',
  curve_type     STRING NOT NULL COMMENT 'spot_no_va = basic risk-free curve, spot_with_va = with volatility adjustment',
  rfr_column     STRING NOT NULL COMMENT 'Column label in the sheet: Euro, Austria, ..., United States',
  maturity_years INT    NOT NULL COMMENT '1 to 150',
  curve_id       STRING COMMENT 'EIOPA curve id, e.g. EUR_31_10_2026_SWP_LLP_20_EXT_40_UFR_3.3',
  spot_rate      DOUBLE COMMENT 'Annual spot rate as a decimal (0.03138 = 3.138 %)',
  source_member  STRING COMMENT 'Workbook inside the zip',
  content_sha256 STRING,
  _ingest_date   DATE,
  _row_hash      STRING,
  _loaded_at     TIMESTAMP
)
CLUSTER BY AUTO
TBLPROPERTIES (delta.enableChangeDataFeed = true)
"""

PARAM_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  reference_date DATE   NOT NULL,
  curve_type     STRING NOT NULL,
  rfr_column     STRING NOT NULL,
  curve_id       STRING,
  coupon_freq    DOUBLE COMMENT 'Coupon frequency of the input instruments (0 = zero coupon)',
  llp            DOUBLE COMMENT 'Last liquid point in years',
  convergence    DOUBLE COMMENT 'Years from LLP until the curve converges to the UFR',
  ufr            DOUBLE COMMENT 'Ultimate forward rate in percent (3.3 = 3.3 %)',
  alpha          DOUBLE COMMENT 'Smith-Wilson convergence speed',
  cra            DOUBLE COMMENT 'Credit risk adjustment in basis points',
  va             DOUBLE COMMENT 'Volatility adjustment in basis points (NULL on the no-VA sheet)',
  source_member  STRING,
  content_sha256 STRING,
  _ingest_date   DATE,
  _row_hash      STRING,
  _loaded_at     TIMESTAMP
)
CLUSTER BY AUTO
TBLPROPERTIES (delta.enableChangeDataFeed = true)
"""


def tables(cfg: Config) -> tuple[str, str]:
    return f"{cfg.catalog}.silver.rfr_curve", f"{cfg.catalog}.silver.rfr_curve_param"


def rfr_cells(spark: SparkSession, cfg: Config) -> DataFrame:
    """Cells of the two labelled sheets, newest content per reference month only."""
    c = (spark.table(f"{cfg.catalog}.bronze.excel_cells")
              .where((F.col("source") == "eiopa_rfr") & F.col("sheet").isin(*SHEETS))
              .withColumn("reference_date",
                          F.try_to_timestamp(F.regexp_extract("member", r"EIOPA_RFR_(\d{8})_", 1),
                                             F.lit("yyyyMMdd")).cast("date"))
              .withColumn("curve_type", F.coalesce(*[F.when(F.col("sheet") == s, F.lit(t)) for s, t in SHEETS.items()])))
    # a corrected re-delivery of the same month has a new content hash: keep the newest one
    w = Window.partitionBy("reference_date").orderBy(F.col("_ingest_date").desc())
    newest = (c.groupBy("reference_date", "content_sha256").agg(F.max("_ingest_date").alias("_ingest_date"))
                .withColumn("_rn", F.row_number().over(w)).where("_rn = 1").select("reference_date", "content_sha256"))
    return c.join(newest, ["reference_date", "content_sha256"])


def reshape(cells: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Wide sheet -> (curve rows, parameter rows). Positions come from the 'Main menu' marker (C9)."""
    key = ["content_sha256", "sheet"]
    marker = (cells.where(F.trim("value") == MARKER)
                   .groupBy(*key).agg(F.min("row_idx").alias("hdr_row"), F.min("col_idx").alias("lbl_col")))
    c = cells.join(marker, key)
    cols = (c.where((F.col("row_idx") == F.col("hdr_row")) & (F.col("col_idx") > F.col("lbl_col")))
             .select(*key, "col_idx", F.trim("value").alias("rfr_column")))
    ids = (c.where((F.col("row_idx") == F.col("hdr_row") + 1) & (F.col("col_idx") > F.col("lbl_col")))
            .select(*key, "col_idx", F.trim("value").alias("curve_id")))
    rows = (c.where((F.col("col_idx") == F.col("lbl_col")) & (F.col("row_idx") > F.col("hdr_row") + 1))
             .select(*key, "row_idx", F.trim("value").alias("row_label")))
    vals = (c.where((F.col("col_idx") > F.col("lbl_col")) & (F.col("row_idx") > F.col("hdr_row") + 1))
             .select(*key, "row_idx", "col_idx", "value", "reference_date", "curve_type", "member", "_ingest_date"))
    long = (vals.join(rows, [*key, "row_idx"]).join(cols, [*key, "col_idx"]).join(ids, [*key, "col_idx"], "left"))

    curve = (long.where(F.col("row_label").rlike(r"^\d+$"))
                 .select("reference_date", "curve_type", "rfr_column",
                         F.col("row_label").cast("int").alias("maturity_years"), "curve_id",
                         F.col("value").try_cast("double").alias("spot_rate"),
                         F.col("member").alias("source_member"), "content_sha256", "_ingest_date"))
    param_cols = [F.max(F.when(F.col("row_label") == lbl, F.col("value").try_cast("double"))).alias(name)
                  for lbl, name in PARAMS.items()]
    param = (long.where(F.col("row_label").isin(*PARAMS))
                 .groupBy("reference_date", "curve_type", "rfr_column", "curve_id",
                          F.col("member").alias("source_member"), "content_sha256", "_ingest_date")
                 .agg(*param_cols))
    return curve, param


def _finish(df: DataFrame, business: list[str]) -> DataFrame:
    return (df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*business)), 256))
              .withColumn("_loaded_at", F.current_timestamp()))


def build(spark: SparkSession, cfg: Config) -> tuple[DataFrame, DataFrame]:
    curve, param = reshape(rfr_cells(spark, cfg))
    curve = _finish(curve, ["curve_id", "spot_rate"])
    param = _finish(param, ["curve_id", *PARAMS.values()]).select(
        "reference_date", "curve_type", "rfr_column", "curve_id", *PARAMS.values(),
        "source_member", "content_sha256", "_ingest_date", "_row_hash", "_loaded_at")
    return curve, param


MERGE_SQL = """
MERGE INTO {target} AS t
USING {{source}} AS s
ON {on}
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""
GRAIN = ["reference_date", "curve_type", "rfr_column"]


def merge(spark: SparkSession, cfg: Config, curve: DataFrame, param: DataFrame) -> dict:
    """Months are never deleted: a month only gets added or corrected."""
    t_curve, t_param = tables(cfg)
    spark.sql(CURVE_DDL.format(table=t_curve))
    spark.sql(PARAM_DDL.format(table=t_param))
    out = {}
    for target, df, grain in ((t_curve, curve, GRAIN + ["maturity_years"]), (t_param, param, GRAIN)):
        on = " AND ".join(f"t.{k} = s.{k}" for k in grain)
        out[target] = spark.sql(MERGE_SQL.format(target=target, on=on), source=df).first().asDict()
    return out


def curve_checks() -> list[Check]:
    return [
        Check("grain_unique", "SELECT count(*) - count(DISTINCT reference_date, curve_type, rfr_column, "
                              "maturity_years) FROM {t}"),
        Check("reference_date_parsed", "SELECT count(*) FROM {t} WHERE reference_date IS NULL"),
        Check("rate_parsed", "SELECT count(*) FROM {t} WHERE spot_rate IS NULL"),
        Check("150_maturities_per_curve", "SELECT count(*) FROM (SELECT reference_date, curve_type, rfr_column "
              "FROM {t} GROUP BY ALL HAVING count(*) <> 150 OR min(maturity_years) <> 1 "
              "OR max(maturity_years) <> 150)"),
        Check("41_curves_per_month_and_type", "SELECT count(*) FROM (SELECT reference_date, curve_type FROM {t} "
              "GROUP BY ALL HAVING count(DISTINCT rfr_column) <> 41)", 0, "warn"),
        Check("rates_plausible", "SELECT count(*) FROM {t} WHERE spot_rate NOT BETWEEN -0.05 AND 0.30", 0, "warn"),
    ]


def param_checks() -> list[Check]:
    return [
        Check("grain_unique", "SELECT count(*) - count(DISTINCT reference_date, curve_type, rfr_column) FROM {t}"),
        Check("ufr_and_llp_present", "SELECT count(*) FROM {t} WHERE ufr IS NULL OR llp IS NULL"),
        Check("va_only_on_va_sheet", "SELECT count(*) FROM {t} WHERE curve_type = 'spot_no_va' AND va IS NOT NULL"),
    ]


def run(spark: SparkSession, cfg: Config) -> dict:
    curve, param = build(spark, cfg)
    counts = merge(spark, cfg, curve, param)
    t_curve, t_param = tables(cfg)
    run_checks(spark, cfg, t_curve, curve_checks())
    run_checks(spark, cfg, t_param, param_checks())
    return counts