"""Silver for the documents (Doc 1 rules C16, C17 and the figure bridge in Doc 1 section 11.1).

  silver.doc_page         one row per PDF page: raw and cleaned text side by side (C16)
  silver.doc_figure       one row per figure/table caption found in the FSR text
  silver.doc_figure_data  the FSR XLSB cell dump, each sheet linked to its figure ('5.12 & 5.13' -> 2 figures)
Sheets without a caption are kept (matched = FALSE) and counted in ops.dq_results, never dropped.
"""
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from riskradar.config import Config
from riskradar.doc_text import captions, clean, sheet_ids
from riskradar.dq import Check, run_checks

FSR_SOURCE = "eiopa_fsr"


def table(cfg: Config, name: str) -> str:
    return f"{cfg.catalog}.silver.{name}"


def _finish(df: DataFrame, business: list[str]) -> DataFrame:
    return (df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*business)), 256))
              .withColumn("_loaded_at", F.current_timestamp()))


def newest_pages(spark: SparkSession, cfg: Config) -> DataFrame:
    """bronze.pdf_pages of the newest content per file (pages are only extracted once per content)."""
    p = spark.table(f"{cfg.catalog}.bronze.pdf_pages")
    w = Window.partitionBy("file_name").orderBy(F.col("_d").desc())
    newest = (p.groupBy("file_name", "content_sha256").agg(F.max("_ingest_date").alias("_d"))
               .withColumn("_rn", F.row_number().over(w)).where("_rn = 1").select("file_name", "content_sha256"))
    return p.join(newest, ["file_name", "content_sha256"])


def build_pages_and_figures(spark: SparkSession, cfg: Config) -> tuple[DataFrame, DataFrame]:
    """Clean every page in Python on the driver (129 pages) and collect the captions."""
    pages = newest_pages(spark, cfg).select("source", "file_name", "page_num", "page_count", "text",
                                            "content_sha256", "_ingest_date").toPandas()
    pages["text_clean"] = pages["text"].map(clean)
    pages["char_count_raw"] = pages["text"].str.len()
    pages["char_count_clean"] = pages["text_clean"].str.len()
    figs, seen = [], set()
    for r in pages.sort_values(["file_name", "page_num"]).to_dict("records"):
        if r["source"] != FSR_SOURCE:
            continue
        for kind, fid, caption in captions(r["text_clean"]):
            if (r["file_name"], kind, fid) not in seen:       # first occurrence = the caption under the chart
                seen.add((r["file_name"], kind, fid))
                figs.append((r["source"], r["file_name"], kind, fid, f"{kind} {fid}", caption, r["page_num"],
                             r["content_sha256"], r["_ingest_date"]))
    page_df = spark.createDataFrame(pages.rename(columns={"text": "text_raw"}), (
        "source STRING, file_name STRING, page_num INT, page_count INT, text_raw STRING, content_sha256 STRING, "
        "_ingest_date DATE, text_clean STRING, char_count_raw INT, char_count_clean INT"))
    fig_df = spark.createDataFrame(pd.DataFrame(figs, columns=[
        "source", "file_name", "figure_kind", "figure_id", "figure_label", "caption", "page_num",
        "content_sha256", "_ingest_date"]), (
        "source STRING, file_name STRING, figure_kind STRING, figure_id STRING, figure_label STRING, "
        "caption STRING, page_num INT, content_sha256 STRING, _ingest_date DATE"))
    page_df = _finish(page_df, ["text_raw", "text_clean", "page_count"]).select(
        "source", "file_name", "page_num", "page_count", "text_raw", "text_clean", "char_count_raw",
        "char_count_clean", "content_sha256", "_ingest_date", "_row_hash", "_loaded_at")
    return page_df, _finish(fig_df, ["caption", "page_num", "figure_label"])


def build_figure_data(spark: SparkSession, cfg: Config, figures: DataFrame) -> DataFrame:
    """XLSB cells (newest content) -> one row per figure x cell, with the caption page if matched."""
    c = spark.table(f"{cfg.catalog}.bronze.excel_cells").where(F.col("source") == FSR_SOURCE)
    newest = (c.groupBy("content_sha256").agg(F.max("_ingest_date").alias("_d"))
                .orderBy(F.col("_d").desc()).limit(1).select("content_sha256"))
    c = c.join(newest, "content_sha256")
    sheets = [r["sheet"] for r in c.select("sheet").distinct().collect()]
    bridge = spark.createDataFrame([(s, k, i) for s in sheets for k, i in sheet_ids(s)],
                                   "sheet STRING, figure_kind STRING, figure_id STRING")
    fig = figures.select("figure_kind", "figure_id", "figure_label", "caption",
                         F.col("page_num").alias("pdf_page"), F.col("file_name").alias("pdf_file"))
    df = (c.join(bridge, "sheet")
           .join(fig, ["figure_kind", "figure_id"], "left")
           .select("figure_kind", "figure_id", F.concat_ws(" ", "figure_kind", "figure_id").alias("figure_label"),
                   "sheet", "row_idx", "col_idx", "value", "value_type",
                   F.col("caption").isNotNull().alias("matched"), "caption", "pdf_file", "pdf_page",
                   "file_name", "content_sha256", "_ingest_date"))
    return _finish(df, ["value", "value_type", "matched", "caption", "pdf_page"])


DDL = {
    "doc_page": """
CREATE TABLE IF NOT EXISTS {table} (
  source STRING, file_name STRING NOT NULL, page_num INT NOT NULL, page_count INT,
  text_raw   STRING COMMENT 'Text exactly as pypdf extracted it (bronze copy)',
  text_clean STRING COMMENT 'Glyph fixes (Ɵ->ti, Ʃ->tt, Ō->ft), NFKC (ﬁ->fi, math italics), spaces tidied; split words kept (C16)',
  char_count_raw INT, char_count_clean INT,
  content_sha256 STRING, _ingest_date DATE, _row_hash STRING, _loaded_at TIMESTAMP
) TBLPROPERTIES (delta.enableChangeDataFeed = true)""",
    "doc_figure": """
CREATE TABLE IF NOT EXISTS {table} (
  source STRING, file_name STRING NOT NULL, figure_kind STRING NOT NULL COMMENT 'Figure or Table',
  figure_id STRING NOT NULL COMMENT '1.1, 5.12, ...', figure_label STRING, caption STRING COMMENT 'First line of the caption',
  page_num INT COMMENT 'PDF page with the caption',
  content_sha256 STRING, _ingest_date DATE, _row_hash STRING, _loaded_at TIMESTAMP
) TBLPROPERTIES (delta.enableChangeDataFeed = true)""",
    "doc_figure_data": """
CREATE TABLE IF NOT EXISTS {table} (
  figure_kind STRING NOT NULL, figure_id STRING NOT NULL, figure_label STRING,
  sheet STRING NOT NULL COMMENT 'XLSB sheet as published (a combined sheet appears once per figure)',
  row_idx INT NOT NULL, col_idx INT NOT NULL, value STRING, value_type STRING,
  matched BOOLEAN COMMENT 'TRUE if the PDF text has a caption for this figure',
  caption STRING, pdf_file STRING, pdf_page INT,
  file_name STRING, content_sha256 STRING, _ingest_date DATE, _row_hash STRING, _loaded_at TIMESTAMP
) CLUSTER BY AUTO TBLPROPERTIES (delta.enableChangeDataFeed = true)""",
}
GRAIN = {"doc_page": ["file_name", "page_num"],
         "doc_figure": ["file_name", "figure_kind", "figure_id"],
         "doc_figure_data": ["figure_kind", "figure_id", "sheet", "row_idx", "col_idx"]}

MERGE_SQL = """
MERGE INTO {target} AS t
USING {{source}} AS s
ON {on}
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE
"""


def build(spark: SparkSession, cfg: Config) -> dict:
    pages, figures = build_pages_and_figures(spark, cfg)
    return {"doc_page": pages, "doc_figure": figures, "doc_figure_data": build_figure_data(spark, cfg, figures)}


def merge(spark: SparkSession, cfg: Config, frames: dict) -> dict:
    """Full snapshot per table; an empty source aborts instead of deleting everything."""
    out = {}
    for name, df in frames.items():
        if df.isEmpty():
            raise ValueError(f"{name}: source is empty - refusing to sync")
        target = table(cfg, name)
        spark.sql(DDL[name].format(table=target))
        on = " AND ".join(f"t.{k} = s.{k}" for k in GRAIN[name])
        out[target] = spark.sql(MERGE_SQL.format(target=target, on=on), source=df).first().asDict()
    return out


def checks() -> dict:
    return {
        "doc_page": [
            Check("grain_unique", "SELECT count(*) - count(DISTINCT file_name, page_num) FROM {t}"),
            Check("all_pages_present", "SELECT count(*) FROM (SELECT file_name FROM {t} GROUP BY file_name "
                                       "HAVING count(*) <> max(page_count))"),
            Check("no_broken_glyphs_left", "SELECT count(*) FROM {t} WHERE text_clean RLIKE '[\u019f\u01a9\u014c\ufffd]'"),
            Check("clean_keeps_all_words",                    # cleaning may drop spaces, never visible characters
                  "SELECT count(*) FROM {t} WHERE length(regexp_replace(text_clean, '\\\\s', '')) "
                  "< 0.98 * length(regexp_replace(text_raw, '\\\\s', ''))", 0, "warn"),
        ],
        "doc_figure": [
            Check("grain_unique", "SELECT count(*) - count(DISTINCT file_name, figure_kind, figure_id) FROM {t}"),
            Check("at_least_100_captions", "SELECT greatest(0, 100 - count(*)) FROM {t}", 0, "warn"),
        ],
        "doc_figure_data": [
            Check("grain_unique", "SELECT count(*) - count(DISTINCT figure_kind, figure_id, sheet, row_idx, col_idx) FROM {t}"),
            Check("all_102_sheets_kept", "SELECT abs(count(DISTINCT sheet) - 102) FROM {t}", 0, "warn"),
            Check("unmatched_figures", "SELECT count(DISTINCT figure_label) FROM {t} WHERE NOT matched", 3, "warn"),
        ],
    }


def run(spark: SparkSession, cfg: Config) -> dict:
    counts = merge(spark, cfg, build(spark, cfg))
    for name, chk in checks().items():
        run_checks(spark, cfg, table(cfg, name), chk)
    return counts