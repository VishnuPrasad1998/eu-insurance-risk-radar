"""GenAI layer, part 1: genai.doc_chunk (Doc 1 section 11) - the cleaned PDF pages cut into chunks.

One row per chunk. Chunks never cross a page (page_start = page_end) and are exact substrings of
silver.doc_page.text_clean, so every later citation points to one page and every evidence quote can be
checked verbatim. `embedding` is created empty here and filled in GA2; a chunk whose text changes gets
its embedding reset to NULL by the MERGE, so a stale vector can never survive a text change.
content_kind (GA3) marks tables of contents and chart-only chunks; only 'text' chunks go to the LLM and to search.
"""
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, functions as F

from riskradar.chunking import MIN_CHARS, OVERLAP, SIZE, chunk_id, chunk_page, content_kind, sha
from riskradar.config import Config
from riskradar.dq import Check, run_checks

DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  chunk_id STRING NOT NULL COMMENT 'doc_id|pNNN|cNN',
  doc_id STRING NOT NULL COMMENT 'gold.dim_document.doc_id',
  file_name STRING,
  page_start INT NOT NULL COMMENT 'PDF page (chunks never cross a page, so page_start = page_end)',
  page_end INT NOT NULL,
  chunk_no INT NOT NULL COMMENT '1..n within the page',
  char_start INT COMMENT 'Offset in silver.doc_page.text_clean (0-based, inclusive)',
  char_end INT COMMENT 'Offset in silver.doc_page.text_clean (exclusive)',
  chunk_text STRING COMMENT 'Exact substring of text_clean[char_start:char_end]',
  char_count INT,
  chunk_sha256 STRING COMMENT 'sha256 of chunk_text',
  chunker STRING COMMENT 'Chunking parameters, e.g. page/1200/200',
  content_kind STRING COMMENT 'text, toc (table of contents) or little_text (charts, captions); only text is used by the LLM',
  embedding ARRAY<FLOAT> COMMENT 'Filled in GA2; NULL until then or after the chunk text changed',
  embedding_model STRING,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT doc_chunk_pk PRIMARY KEY (chunk_id)
) TBLPROPERTIES (delta.enableChangeDataFeed = true)
COMMENT 'PDF text chunks for retrieval and theme extraction (GenAI layer)'"""

COLS = ["chunk_id", "doc_id", "file_name", "page_start", "page_end", "chunk_no", "char_start", "char_end",
        "chunk_text", "char_count", "chunk_sha256", "chunker", "content_kind"]
SCHEMA = ("chunk_id STRING, doc_id STRING, file_name STRING, page_start INT, page_end INT, chunk_no INT, "
          "char_start INT, char_end INT, chunk_text STRING, char_count INT, chunk_sha256 STRING, chunker STRING, "
          "content_kind STRING")
KEEP_EMBEDDING = ", ".join(f"t.{c} = s.{c}" for c in COLS + ["_row_hash", "_loaded_at"])

# Same text (sha) but other metadata changed -> update everything except the embedding.
# Text changed -> update everything, which resets the embedding to NULL (the source carries NULL).
MERGE_SQL = """
MERGE INTO {target} AS t
USING {{source}} AS s
ON t.chunk_id = s.chunk_id
WHEN MATCHED AND t._row_hash <> s._row_hash AND t.chunk_sha256 = s.chunk_sha256 THEN UPDATE SET """ + KEEP_EMBEDDING + """
WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE
"""


def table(cfg: Config) -> str:
    return f"{cfg.catalog}.genai.doc_chunk"


def build(spark: SparkSession, cfg: Config, size: int = SIZE, overlap: int = OVERLAP) -> DataFrame:
    """Chunk every page of every document in gold.dim_document (nothing is written)."""
    pages = (spark.table(f"{cfg.catalog}.silver.doc_page").alias("p")
             .join(spark.table(f"{cfg.catalog}.gold.dim_document").alias("d"), "file_name")
             .select("d.doc_id", "file_name", "p.page_num", "p.text_clean").toPandas())
    chunker = f"page/{size}/{overlap}"
    rows = []
    for r in pages.to_dict("records"):                      # 129 pages: plain Python on the driver
        for n, start, end, body in chunk_page(r["text_clean"], size, overlap, MIN_CHARS):
            rows.append((chunk_id(r["doc_id"], r["page_num"], n), r["doc_id"], r["file_name"], r["page_num"],
                         r["page_num"], n, start, end, body, len(body), sha(body), chunker, content_kind(body)))
    df = spark.createDataFrame(pd.DataFrame(rows, columns=COLS), SCHEMA)
    return (df.withColumn("embedding", F.lit(None).cast("array<float>"))
              .withColumn("embedding_model", F.lit(None).cast("string"))
              .withColumn("_row_hash", F.sha2(F.concat_ws("|", "chunk_sha256", "chunker", "char_start",
                                                         "content_kind"), 256))
              .withColumn("_loaded_at", F.current_timestamp()))


def merge(spark: SparkSession, cfg: Config, df: DataFrame) -> dict:
    """Full snapshot; an unchanged chunk keeps its row (and its embedding), a changed one is reset."""
    if df.isEmpty():
        raise ValueError(f"{table(cfg)}: no chunks built - refusing to sync (would delete everything)")
    t = table(cfg)
    spark.sql(DDL.format(table=t))
    if "content_kind" not in spark.table(t).columns:            # table created in GA1: add the GA3 column
        spark.sql(f"ALTER TABLE {t} ADD COLUMNS (content_kind STRING COMMENT 'text, toc or little_text' "
                  f"AFTER chunker)")
    return spark.sql(MERGE_SQL.format(target=t), source=df).first().asDict()


def checks(cfg: Config) -> list[Check]:
    p = f"{cfg.catalog}.silver.doc_page"
    return [
        Check("pk_unique", "SELECT count(*) - count(DISTINCT chunk_id) FROM {t}"),
        Check("max_1200_chars", "SELECT count(*) FROM {t} WHERE char_count > 1200 OR char_count = 0"),
        Check("exact_substring_of_page", f"SELECT count(*) FROM {{t}} c JOIN {p} p "
              f"ON p.file_name = c.file_name AND p.page_num = c.page_start "
              f"WHERE substring(p.text_clean, c.char_start + 1, c.char_end - c.char_start) <> c.chunk_text"),
        Check("every_text_page_chunked", f"SELECT count(*) FROM {p} p LEFT ANTI JOIN {{t}} c "
              f"ON c.file_name = p.file_name AND c.page_start = p.page_num "
              f"WHERE length(trim(p.text_clean)) >= {MIN_CHARS}"),
        Check("last_chunk_reaches_page_end", f"SELECT count(*) FROM (SELECT file_name, page_start, max(char_end) e "
              f"FROM {{t}} GROUP BY ALL) c JOIN {p} p ON p.file_name = c.file_name AND p.page_num = c.page_start "
              f"WHERE c.e <> length(p.text_clean)"),
        Check("doc_in_dim_document", f"SELECT count(*) FROM {{t}} c LEFT ANTI JOIN {cfg.catalog}.gold.dim_document d "
              f"USING (doc_id)"),
        Check("near_empty_pages_skipped", f"SELECT count(*) FROM {p} WHERE length(trim(text_clean)) < {MIN_CHARS}",
              10, "warn"),
        Check("content_kind_set", "SELECT count(*) FROM {t} WHERE content_kind NOT IN ('text', 'toc', 'little_text') "
              "OR content_kind IS NULL"),
        Check("non_text_share_pct", "SELECT 100 * avg(CASE WHEN content_kind <> 'text' THEN 1 ELSE 0 END) FROM {t}",
              20, "warn"),
    ]


def run(spark: SparkSession, cfg: Config) -> dict:
    counts = merge(spark, cfg, build(spark, cfg))
    run_checks(spark, cfg, table(cfg), checks(cfg))
    return counts