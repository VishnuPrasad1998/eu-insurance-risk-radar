"""Gold part 3 (Doc 1 sections 6 and 9): climate facts, the KPI tables K1-K20 and the reconciliation tests.

  fact_climate_loss         country x year            CATDAT losses (2024 prices)
  fact_climate_loss_hazard  country x hazard          CATDAT 1980-2024 totals per hazard
  kpi_country_year          country x year (1980-2024) K1-K4, K6, K7, K9-K12, K18 (year)
  kpi_country_quarter       country x quarter          K13-K18 (quarter), ECB AAA 10y at quarter end
  kpi_rates_month           month-end                  K19, K20
  kpi_decade   (view)       decade / window            K5
  kpi_hazard_mix (view)     country x hazard           K8
Ratio KPIs are ratio-of-sums. Power BI recomputes them as measures (PB1); a test there checks both tiers agree.
"""
from pyspark.sql import DataFrame, SparkSession, functions as F

from riskradar.config import Config
from riskradar.dq import Check, run_checks
from riskradar.gold_common import gold, sync


# --------------------------------------------------------------------------- climate facts
def ddl_facts(cfg: Config) -> dict:
    c = cfg.catalog
    fk = lambda name, col, dim: (f"CONSTRAINT {name}_{col}_fk FOREIGN KEY ({col}) "
                                 f"REFERENCES {c}.gold.{dim} ({col})")
    return {
        "fact_climate_loss": f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  country_key STRING NOT NULL, date_key INT NOT NULL COMMENT 'Year-end of the loss year',
  total_loss_meur DECIMAL(20,6) COMMENT 'Million EUR, 2024 prices; published blank = 0 (C12)',
  insured_loss_meur DECIMAL(20,6) COMMENT 'Million EUR, 2024 prices; published blank = 0 (C12)',
  fatalities INT COMMENT 'NULL where not published', total_loss_blank BOOLEAN,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_climate_loss_pk PRIMARY KEY (country_key, date_key),
  {fk('fact_climate_loss', 'country_key', 'dim_country')}, {fk('fact_climate_loss', 'date_key', 'dim_date')}
) COMMENT 'EEA CATDAT weather- and climate-related losses per country and year (C11-C13)'""",
        "fact_climate_loss_hazard": f"""
CREATE TABLE IF NOT EXISTS {{table}} (
  country_key STRING NOT NULL, hazard_key STRING NOT NULL,
  total_loss_meur DECIMAL(20,6), insured_loss_meur DECIMAL(20,6), fatalities INT,
  _row_hash STRING, _loaded_at TIMESTAMP,
  CONSTRAINT fact_climate_loss_hazard_pk PRIMARY KEY (country_key, hazard_key),
  {fk('fact_climate_loss_hazard', 'country_key', 'dim_country')},
  {fk('fact_climate_loss_hazard', 'hazard_key', 'dim_hazard')}
) COMMENT 'EEA CATDAT losses per country and hazard, 1980-2024 total (no yearly split is published)'""",
    }


def build_climate_facts(spark: SparkSession, cfg: Config) -> dict:
    s = f"{cfg.catalog}.silver"
    year = spark.table(f"{s}.catdat_country_year").select(
        "country_key", (F.col("year") * 10000 + 1231).alias("date_key"),
        F.col("total_loss_meur").cast("decimal(20,6)").alias("total_loss_meur"),
        F.col("insured_loss_meur").cast("decimal(20,6)").alias("insured_loss_meur"),
        F.col("fatalities").cast("int").alias("fatalities"), "total_loss_blank")
    hazard = spark.table(f"{s}.catdat_country_hazard").select(
        "country_key", "hazard_key",
        F.col("total_loss_meur").cast("decimal(20,6)").alias("total_loss_meur"),
        F.col("insured_loss_meur").cast("decimal(20,6)").alias("insured_loss_meur"),
        F.col("fatalities").cast("int").alias("fatalities"))
    return {"fact_climate_loss": year, "fact_climate_loss_hazard": hazard}


# --------------------------------------------------------------------------- KPI tables (SQL on gold facts)
def kpi_country_year_sql(cfg: Config) -> str:
    g = f"{cfg.catalog}.gold"
    return f"""
WITH loss AS (
  SELECT country_key, CAST(date_key / 10000 AS INT) AS year,
         CAST(total_loss_meur AS DOUBLE) AS total_loss_meur, CAST(insured_loss_meur AS DOUBLE) AS insured_loss_meur
  FROM {g}.fact_climate_loss),
macro AS (
  SELECT country_key, CAST(date_key / 10000 AS INT) AS year, CAST(gdp_meur AS DOUBLE) AS gdp_meur, population,
         gdp_deflator FROM {g}.fact_macro),
defl_2024 AS (SELECT country_key, gdp_deflator AS deflator_2024 FROM macro WHERE year = 2024),
uw AS (   -- S.05.01 non-life, Q4 year-to-date = the full year
  SELECT country_key, CAST(date_key / 10000 AS INT) AS year,
         max(CASE WHEN item_key = 'S.05.01|R0110' THEN CAST(value_ytd_meur AS DOUBLE) END) AS nl_direct_gwp_meur,
         max(CASE WHEN item_key = 'S.05.01|R0300' THEN CAST(value_ytd_meur AS DOUBLE) END) AS nl_net_earned_premium_meur,
         max(CASE WHEN item_key = 'S.05.01|R0400' THEN CAST(value_ytd_meur AS DOUBLE) END) AS nl_net_claims_meur,
         max(CASE WHEN item_key = 'S.05.01|R0550' THEN CAST(value_ytd_meur AS DOUBLE) END) AS nl_expenses_meur
  FROM {g}.fact_underwriting WHERE date_key % 10000 = 1231 GROUP BY 1, 2),
eof AS (  -- K10: all undertaking types that carry amounts (Life, Non-Life, Other, Not published)
  SELECT country_key, CAST(date_key / 10000 AS INT) AS year,
         sum(CAST(eligible_own_funds_scr_meur AS DOUBLE)) AS eligible_own_funds_q4_meur
  FROM {g}.fact_solvency WHERE date_key % 10000 = 1231 AND undertaking_type_key <> 'all' GROUP BY 1, 2),
base AS (
  SELECT l.country_key, l.year, l.total_loss_meur, l.insured_loss_meur,
         l.total_loss_meur - l.insured_loss_meur AS uninsured_loss_meur,
         m.gdp_meur, m.population, m.gdp_deflator / d.deflator_2024 AS price_factor_to_current,
         u.nl_direct_gwp_meur, u.nl_net_earned_premium_meur, u.nl_net_claims_meur, u.nl_expenses_meur,
         e.eligible_own_funds_q4_meur,
         sum(l.insured_loss_meur) OVER w10 AS insured_10y, sum(l.total_loss_meur) OVER w10 AS total_10y,
         count(*) OVER w10 AS years_in_window
  FROM loss l
  LEFT JOIN macro m USING (country_key, year)
  LEFT JOIN defl_2024 d USING (country_key)
  LEFT JOIN uw u USING (country_key, year)
  LEFT JOIN eof e USING (country_key, year)
  WINDOW w10 AS (PARTITION BY l.country_key ORDER BY l.year ROWS BETWEEN 9 PRECEDING AND CURRENT ROW))
SELECT country_key, year * 10000 + 1231 AS date_key, year,
  total_loss_meur,                                                                         -- K1
  insured_loss_meur,                                                                       -- K2
  uninsured_loss_meur,
  CASE WHEN total_loss_meur > 0 THEN 100 * (1 - insured_loss_meur / total_loss_meur) END AS protection_gap_pct,   -- K3
  CASE WHEN years_in_window = 10 AND total_10y > 0
       THEN 100 * (1 - insured_10y / total_10y) END AS protection_gap_10y_pct,           -- K4
  population, gdp_meur, price_factor_to_current,
  uninsured_loss_meur * 1e6 / population AS uninsured_per_capita_eur,                    -- K6
  100 * uninsured_loss_meur * price_factor_to_current / gdp_meur AS uninsured_pct_gdp,   -- K7 (same price basis)
  nl_net_earned_premium_meur,
  100 * insured_loss_meur / nl_net_earned_premium_meur AS cat_burden_pct,                -- K9 (Doc 1 definition)
  100 * insured_loss_meur * price_factor_to_current / nl_net_earned_premium_meur AS cat_burden_cp_pct,
  eligible_own_funds_q4_meur,
  100 * insured_loss_meur / eligible_own_funds_q4_meur AS cat_loss_to_eof_pct,           -- K10 (Doc 1 definition)
  100 * insured_loss_meur * price_factor_to_current / eligible_own_funds_q4_meur AS cat_loss_to_eof_cp_pct,
  nl_direct_gwp_meur,
  100 * nl_direct_gwp_meur / gdp_meur AS penetration_pct,                                 -- K11
  nl_direct_gwp_meur * 1e6 / population AS density_eur,                                   -- K12
  nl_net_claims_meur / nl_net_earned_premium_meur AS net_loss_ratio,                      -- K18 (full year)
  nl_expenses_meur / nl_net_earned_premium_meur AS net_expense_ratio,
  (nl_net_claims_meur + nl_expenses_meur) / nl_net_earned_premium_meur AS net_combined_ratio
FROM base"""


def kpi_country_quarter_sql(cfg: Config) -> str:
    g, s = f"{cfg.catalog}.gold", f"{cfg.catalog}.silver"
    return f"""
WITH sol AS (
  SELECT country_key, date_key,
    sum(CASE WHEN undertaking_type_key <> 'all' THEN CAST(eligible_own_funds_scr_meur AS DOUBLE) END) AS eof_scr,
    sum(CASE WHEN undertaking_type_key <> 'all' THEN CAST(scr_meur AS DOUBLE) END) AS scr,
    sum(CASE WHEN undertaking_type_key <> 'all' THEN CAST(eligible_own_funds_mcr_meur AS DOUBLE) END) AS eof_mcr,
    sum(CASE WHEN undertaking_type_key <> 'all' THEN CAST(mcr_meur AS DOUBLE) END) AS mcr,
    sum(CASE WHEN undertaking_type_key <> 'all' THEN CAST(eof_tier1_unrestricted_meur AS DOUBLE)
             + CAST(eof_tier1_restricted_meur AS DOUBLE) END) AS tier1,
    max(CASE WHEN undertaking_type_key = 'all' THEN scr_ratio_published END) AS scr_ratio_published,
    max(CASE WHEN undertaking_type_key = 'all' THEN scr_ratio_p10 END) AS scr_ratio_p10,
    max(CASE WHEN undertaking_type_key = 'all' THEN scr_ratio_p50 END) AS scr_ratio_p50,
    max(CASE WHEN undertaking_type_key = 'all' THEN scr_ratio_p90 END) AS scr_ratio_p90,
    max(CASE WHEN undertaking_type_key = 'all' THEN mcr_ratio_published END) AS mcr_ratio_published
  FROM {g}.fact_solvency GROUP BY 1, 2),
uw AS (
  SELECT country_key, date_key,
    max(CASE WHEN item_key = 'S.05.01|R0300' THEN CAST(value_ytd_meur AS DOUBLE) END) AS earned,
    max(CASE WHEN item_key = 'S.05.01|R0400' THEN CAST(value_ytd_meur AS DOUBLE) END) AS claims,
    max(CASE WHEN item_key = 'S.05.01|R0550' THEN CAST(value_ytd_meur AS DOUBLE) END) AS expenses
  FROM {g}.fact_underwriting GROUP BY 1, 2),
pub AS (  -- published Z0001 / Z0002 (non-life) for the reconciliation; ratios are kept out of the fact (C8)
  SELECT c.country_key, CAST(date_format(o.quarter_end, 'yyyyMMdd') AS INT) AS date_key,
    max(CASE WHEN o.item_code = 'Z0001' THEN CAST(o.value AS DOUBLE) END) AS combined_ratio_published,
    max(CASE WHEN o.item_code = 'Z0002' THEN CAST(o.value AS DOUBLE) END) AS expense_ratio_published
  FROM {s}.eiopa_sq_observation o JOIN {g}.dim_country c ON c.eiopa_name = o.reporting_country
  WHERE o.template = 'S.05.01' AND o.item_code IN ('Z0001', 'Z0002') AND NOT o.is_aggregate GROUP BY 1, 2),
ecb AS (  -- last ECB AAA 10y observation on or before each quarter end
  SELECT q.date_key, f.value AS ecb_aaa_10y_cont_pct,
         row_number() OVER (PARTITION BY q.date_key ORDER BY f.date_key DESC) AS rn
  FROM (SELECT DISTINCT date_key FROM sol) q
  JOIN {g}.fact_market_series f ON f.series_key LIKE 'YC.%' AND f.date_key <= q.date_key
                                AND f.date_key > q.date_key - 10000),
rfr AS (
  SELECT date_key, spot_rate AS eur_10y_rfr FROM {g}.fact_rfr_curve
  WHERE country_key = 'EA' AND curve_type = 'spot_no_va' AND maturity_years = 10),
joined AS (
  SELECT s.*, u.earned, u.claims, u.expenses, p.combined_ratio_published, p.expense_ratio_published,
         e.ecb_aaa_10y_cont_pct, r.eur_10y_rfr,
         lag(s.scr_ratio_published) OVER (PARTITION BY s.country_key ORDER BY s.date_key) AS prev_ratio,
         lag(s.date_key) OVER (PARTITION BY s.country_key ORDER BY s.date_key) AS prev_date_key
  FROM sol s
  LEFT JOIN uw u USING (country_key, date_key)
  LEFT JOIN pub p USING (country_key, date_key)
  LEFT JOIN ecb e ON e.date_key = s.date_key AND e.rn = 1
  LEFT JOIN rfr r ON r.date_key = s.date_key)
SELECT country_key, date_key,
  eof_scr / scr AS scr_ratio_recomputed,                                                 -- K13
  scr_ratio_published,
  CASE WHEN prev_date_key = CAST(date_format(last_day(add_months(to_date(CAST(date_key AS STRING), 'yyyyMMdd'), -3)),
                                             'yyyyMMdd') AS INT)
       THEN scr_ratio_published - prev_ratio END AS scr_ratio_qoq,                        -- K14
  scr_ratio_p10, scr_ratio_p50, scr_ratio_p90,
  scr_ratio_p90 - scr_ratio_p10 AS scr_ratio_p90_p10_spread,                             -- K15
  100 * tier1 / eof_scr AS tier1_share_pct,                                              -- K16
  mcr_ratio_published, eof_mcr / mcr AS mcr_ratio_recomputed,                            -- K17
  claims / earned AS net_loss_ratio_ytd,                                                 -- K18 (year to date)
  expenses / earned AS net_expense_ratio_ytd,
  (claims + expenses) / earned AS net_combined_ratio_ytd,
  combined_ratio_published, expense_ratio_published,
  ecb_aaa_10y_cont_pct, 100 * (exp(ecb_aaa_10y_cont_pct / 100) - 1) AS ecb_aaa_10y_annual_pct,
  eur_10y_rfr
FROM joined"""


def kpi_rates_month_sql(cfg: Config) -> str:
    g = f"{cfg.catalog}.gold"
    return f"""
WITH curve AS (
  SELECT date_key,
    max(CASE WHEN curve_type = 'spot_no_va' AND maturity_years = 10 THEN spot_rate END) AS r10,
    max(CASE WHEN curve_type = 'spot_no_va' AND maturity_years = 2 THEN spot_rate END) AS r2,
    max(CASE WHEN curve_type = 'spot_no_va' AND maturity_years = 20 THEN spot_rate END) AS r20,
    max(CASE WHEN curve_type = 'spot_with_va' AND maturity_years = 10 THEN spot_rate END) AS r10_va,
    max(CASE WHEN curve_type = 'spot_with_va' THEN va_bp END) AS va_bp
  FROM {g}.fact_rfr_curve WHERE country_key = 'EA' GROUP BY date_key),
ecb AS (
  SELECT c.date_key, f.date_key AS ecb_date_key, f.value AS ecb_cont_pct,
         row_number() OVER (PARTITION BY c.date_key ORDER BY f.date_key DESC) AS rn
  FROM curve c JOIN {g}.fact_market_series f
    ON f.series_key LIKE 'YC.%' AND f.date_key <= c.date_key AND f.date_key > c.date_key - 100)
SELECT c.date_key,
  100 * r10 AS eur_rfr_10y_pct,                                                          -- K19 level
  10000 * (r20 - r2) AS eur_rfr_slope_20y_2y_bp,                                         -- K19 slope
  va_bp,                                                                                 -- K19 VA
  10000 * (r10_va - r10) AS with_va_minus_basic_10y_bp,
  e.ecb_date_key, e.ecb_cont_pct AS ecb_aaa_10y_cont_pct,
  100 * (exp(e.ecb_cont_pct / 100) - 1) AS ecb_aaa_10y_annual_pct,
  10000 * (r10 - (exp(e.ecb_cont_pct / 100) - 1)) AS rfr_minus_ecb_aaa_10y_bp           -- K20
FROM curve c LEFT JOIN ecb e ON e.date_key = c.date_key AND e.rn = 1"""


KPI_DDL = {
    "kpi_country_year": "CONSTRAINT kpi_country_year_pk PRIMARY KEY (country_key, date_key)",
    "kpi_country_quarter": "CONSTRAINT kpi_country_quarter_pk PRIMARY KEY (country_key, date_key)",
    "kpi_rates_month": "CONSTRAINT kpi_rates_month_pk PRIMARY KEY (date_key)",
}
KPI_KEYS = {"kpi_country_year": ["country_key", "date_key"], "kpi_country_quarter": ["country_key", "date_key"],
            "kpi_rates_month": ["date_key"]}
KPI_COMMENT = {
    "kpi_country_year": "K1-K4, K6, K7, K9-K12, K18 per country and year (ratio-of-sums; see Doc 1 section 9)",
    "kpi_country_quarter": "K13-K18 per country and quarter, ECB AAA 10y at quarter end",
    "kpi_rates_month": "K19 (EIOPA euro curve level, slope, VA) and K20 (vs ECB AAA 10y) per month-end",
}


COLUMN_COMMENTS = {
    "total_loss_meur": "K1 total climate loss, m EUR, 2024 prices", "insured_loss_meur": "K2 insured climate loss",
    "protection_gap_pct": "K3 = 100 * (1 - insured / total)", "protection_gap_10y_pct": "K4 = K3 over the 10 years to this year",
    "price_factor_to_current": "GDP deflator(year) / deflator(2024): converts 2024-price losses to current prices",
    "uninsured_per_capita_eur": "K6", "uninsured_pct_gdp": "K7 (losses converted to current prices first)",
    "cat_burden_pct": "K9 = insured loss / non-life net earned premium (Doc 1 definition, 2024-price losses)",
    "cat_burden_cp_pct": "K9 with losses in current prices", "cat_loss_to_eof_pct": "K10 = insured loss / Q4 eligible own funds",
    "cat_loss_to_eof_cp_pct": "K10 with losses in current prices", "penetration_pct": "K11 = direct non-life GWP / GDP",
    "density_eur": "K12 = direct non-life GWP per inhabitant", "net_combined_ratio": "K18 full year (Q4 YTD)",
    "scr_ratio_recomputed": "K13 = sum(eligible own funds) / sum(SCR) over undertaking types",
    "scr_ratio_published": "R0620, All undertaking types", "scr_ratio_qoq": "K14, NULL if the previous quarter is missing",
    "scr_ratio_p90_p10_spread": "K15 (published percentiles, not aggregatable)", "tier1_share_pct": "K16",
    "mcr_ratio_published": "K17", "net_combined_ratio_ytd": "K18 year to date",
    "ecb_aaa_10y_annual_pct": "ECB AAA 10y converted from continuous to annual compounding",
    "eur_rfr_10y_pct": "K19 level", "eur_rfr_slope_20y_2y_bp": "K19 slope", "rfr_minus_ecb_aaa_10y_bp": "K20",
}


def kpi_ddl(spark: SparkSession, cfg: Config, name: str, df: DataFrame) -> str:
    """DDL from the DataFrame schema: key columns NOT NULL + PK, KPI ids as column comments, then audit columns."""
    cols = []
    for f in df.schema.fields:
        nn = " NOT NULL" if f.name in KPI_KEYS[name] else ""
        cm = f" COMMENT '{COLUMN_COMMENTS[f.name]}'" if f.name in COLUMN_COMMENTS else ""
        cols.append(f"`{f.name}` {f.dataType.simpleString().upper()}{nn}{cm}")
    cols += ["_row_hash STRING", "_loaded_at TIMESTAMP", KPI_DDL[name]]
    return "CREATE TABLE IF NOT EXISTS {table} (\n  " + ",\n  ".join(cols) + f"\n) COMMENT '{KPI_COMMENT[name]}'"


VIEWS = {
    "kpi_decade": """
CREATE OR REPLACE VIEW {g}.kpi_decade COMMENT 'K5: insured share of climate losses, all 38 countries pooled' AS
SELECT period, 100 * sum(insured_loss_meur) / sum(total_loss_meur) AS insured_share_pct,
       sum(total_loss_meur) AS total_loss_meur, sum(insured_loss_meur) AS insured_loss_meur, count(DISTINCT year) AS years
FROM (SELECT *, CAST(date_key / 10000 AS INT) AS year,
             max(CAST(date_key / 10000 AS INT)) OVER () AS last_year FROM {g}.fact_climate_loss) l
LATERAL VIEW explode(array(
  concat(CAST(floor(year / 10) * 10 AS STRING), '-', CAST(least(floor(year / 10) * 10 + 9, last_year) AS STRING)),
  CASE WHEN year BETWEEN last_year - 9 AND last_year THEN concat(CAST(last_year - 9 AS STRING), '-',
       CAST(last_year AS STRING)) END)) p AS period
WHERE period IS NOT NULL
GROUP BY period""",
    "kpi_hazard_mix": """
CREATE OR REPLACE VIEW {g}.kpi_hazard_mix COMMENT 'K8: share of 1980-2024 losses by hazard per country' AS
SELECT h.country_key, h.hazard_key, d.hazard_label, h.total_loss_meur,
       100 * h.total_loss_meur / sum(h.total_loss_meur) OVER (PARTITION BY h.country_key) AS share_of_country_pct,
       h.insured_loss_meur
FROM {g}.fact_climate_loss_hazard h JOIN {g}.dim_hazard d USING (hazard_key)""",
}


# --------------------------------------------------------------------------- orchestration
def build(spark: SparkSession, cfg: Config) -> dict:
    return build_climate_facts(spark, cfg)


def build_kpis(spark: SparkSession, cfg: Config) -> dict:
    return {"kpi_country_year": spark.sql(kpi_country_year_sql(cfg)),
            "kpi_country_quarter": spark.sql(kpi_country_quarter_sql(cfg)),
            "kpi_rates_month": spark.sql(kpi_rates_month_sql(cfg))}


def merge(spark: SparkSession, cfg: Config) -> dict:
    """Climate facts first (the KPIs read them), then KPI tables, then the views."""
    out, d = {}, ddl_facts(cfg)
    keys = {"fact_climate_loss": ["country_key", "date_key"], "fact_climate_loss_hazard": ["country_key", "hazard_key"]}
    for n, df in build(spark, cfg).items():
        out[gold(cfg, n)] = sync(spark, df, gold(cfg, n), keys[n], d[n])
    for n, df in build_kpis(spark, cfg).items():
        out[gold(cfg, n)] = sync(spark, df, gold(cfg, n), KPI_KEYS[n], kpi_ddl(spark, cfg, n, df))
    for sql in VIEWS.values():
        spark.sql(sql.format(g=f"{cfg.catalog}.gold"))
    return out


# --------------------------------------------------------------------------- checks: Doc 1 section 10 + sanity values
def checks(cfg: Config) -> dict:
    g, s = f"{cfg.catalog}.gold", f"{cfg.catalog}.silver"
    near = lambda name, sql, target, tol: Check(name, f"SELECT coalesce(abs(({sql}) - {target}), 999)", tol, "warn")
    return {
        "fact_climate_loss": [
            Check("pk_unique", "SELECT count(*) - count(DISTINCT country_key, date_key) FROM {t}"),
            Check("fk_country_key", f"SELECT count(*) FROM {{t}} f LEFT ANTI JOIN {g}.dim_country d USING (country_key)"),
            Check("dq16_insured_le_total", "SELECT count(*) FROM {t} WHERE insured_loss_meur > total_loss_meur"),
        ],
        "fact_climate_loss_hazard": [
            Check("pk_unique", "SELECT count(*) - count(DISTINCT country_key, hazard_key) FROM {t}"),
            Check("fk_hazard_key", f"SELECT count(*) FROM {{t}} f LEFT ANTI JOIN {g}.dim_hazard d USING (hazard_key)"),
        ],
        "kpi_country_year": [
            Check("pk_unique", "SELECT count(*) - count(DISTINCT country_key, date_key) FROM {t}"),
            Check("gap_between_0_and_100", "SELECT count(*) FROM {t} WHERE protection_gap_pct NOT BETWEEN 0 AND 100"),
            near("k1_de_2021", f"SELECT total_loss_meur FROM {{t}} WHERE country_key = 'DE' AND year = 2021", 40126, 1),
            near("k2_de_2021", f"SELECT insured_loss_meur FROM {{t}} WHERE country_key = 'DE' AND year = 2021", 9330, 1),
            near("k3_de_2015_2024", f"SELECT 100 * (1 - sum(insured_loss_meur) / sum(total_loss_meur)) FROM {{t}} "
                 f"WHERE country_key = 'DE' AND year BETWEEN 2015 AND 2024", 77, 0.5),
            near("k3_it_2015_2024", f"SELECT 100 * (1 - sum(insured_loss_meur) / sum(total_loss_meur)) FROM {{t}} "
                 f"WHERE country_key = 'IT' AND year BETWEEN 2015 AND 2024", 98, 0.5),
            near("k4_equals_window_k3", f"SELECT protection_gap_10y_pct FROM {{t}} WHERE country_key = 'DE' AND year = 2024",
                 f"(SELECT 100 * (1 - sum(insured_loss_meur) / sum(total_loss_meur)) FROM {{t}} "
                 f"WHERE country_key = 'DE' AND year BETWEEN 2015 AND 2024)", 0.0001),
            near("k6_de_2024", f"SELECT uninsured_per_capita_eur FROM {{t}} WHERE country_key = 'DE' AND year = 2024", 34.0, 0.1),
            near("k7_de_2024", f"SELECT uninsured_pct_gdp FROM {{t}} WHERE country_key = 'DE' AND year = 2024", 0.065, 0.001),
            near("k9_el_2023", f"SELECT cat_burden_pct FROM {{t}} WHERE country_key = 'EL' AND year = 2023", 23.1, 0.1),
            near("k10_cz_2024", f"SELECT cat_loss_to_eof_pct FROM {{t}} WHERE country_key = 'CZ' AND year = 2024", 15.3, 0.1),
            near("k11_nl_2024", f"SELECT penetration_pct FROM {{t}} WHERE country_key = 'NL' AND year = 2024", 6.86, 0.01),
            near("k12_nl_2024", f"SELECT density_eur FROM {{t}} WHERE country_key = 'NL' AND year = 2024", 4265, 1),
        ],
        "kpi_country_quarter": [
            Check("pk_unique", "SELECT count(*) - count(DISTINCT country_key, date_key) FROM {t}"),
            Check("dq5_all_rows_ratios_only", f"SELECT count(*) FROM {g}.fact_solvency WHERE undertaking_type_key = 'all' "
                  f"AND (eligible_own_funds_scr_meur IS NOT NULL OR scr_meur IS NOT NULL)"),
            Check("dq6_scr_recompute_pct_off",                       # % of country-quarters off by > 0.005; max 5 %
                  "SELECT 100 * avg(CASE WHEN abs(scr_ratio_recomputed - scr_ratio_published) > 0.005 THEN 1 ELSE 0 END) "
                  "FROM {t} WHERE scr_ratio_recomputed IS NOT NULL AND scr_ratio_published IS NOT NULL", 5),
            Check("dq7_scr_ratio_range", "SELECT count(*) FROM {t} WHERE scr_ratio_published <= 0 OR scr_ratio_published >= 50"),
            Check("dq10_combined_ratio_pct_off",
                  "SELECT 100 * avg(CASE WHEN round(net_combined_ratio_ytd, 2) <> round(combined_ratio_published, 2) "
                  "THEN 1 ELSE 0 END) FROM {t} WHERE net_combined_ratio_ytd IS NOT NULL AND combined_ratio_published IS NOT NULL", 5),
            Check("dq11_expense_ratio_pct_off",
                  "SELECT 100 * avg(CASE WHEN round(net_expense_ratio_ytd, 2) <> round(expense_ratio_published, 2) "
                  "THEN 1 ELSE 0 END) FROM {t} WHERE net_expense_ratio_ytd IS NOT NULL AND expense_ratio_published IS NOT NULL", 5),
            near("k13_de_2026q2", "SELECT scr_ratio_recomputed FROM {t} WHERE country_key = 'DE' AND date_key = 20260630", 3.0387, 0.0001),
            near("k15_de_2026q2", "SELECT scr_ratio_p90_p10_spread FROM {t} WHERE country_key = 'DE' AND date_key = 20260630", 3.71, 0.01),
            near("k16_de_2026q2", "SELECT tier1_share_pct FROM {t} WHERE country_key = 'DE' AND date_key = 20260630", 94.6, 0.1),
            near("k17_de_2026q2", "SELECT mcr_ratio_published FROM {t} WHERE country_key = 'DE' AND date_key = 20260630", 8.80, 0.01),
        ],
        "kpi_rates_month": [
            Check("pk_unique", "SELECT count(*) - count(DISTINCT date_key) FROM {t}"),
            Check("dq13_va_positive", "SELECT count(*) FROM {t} WHERE NOT va_bp > 0"),
            Check("with_va_curve_exactly_va_above", "SELECT max(abs(with_va_minus_basic_10y_bp - va_bp)) FROM {t}", 0.01),
            near("k19_level_2026_10", "SELECT eur_rfr_10y_pct FROM {t} WHERE date_key = 20261031", 3.348, 0.001),
            near("k19_slope_2026_10", "SELECT eur_rfr_slope_20y_2y_bp FROM {t} WHERE date_key = 20261031", 8.2, 0.1),
            near("k20_2026_10", "SELECT rfr_minus_ecb_aaa_10y_bp FROM {t} WHERE date_key = 20261031", -7.4, 0.2),
        ],
        "eea_reconciliation": [                              # C6: EEA published vs sum of countries, direct GWP
            Check("eea_vs_countries_gwp_pct_off",
                  f"SELECT 100 * max(abs(c.v - e.v) / e.v) FROM "
                  f"(SELECT reference_period, sum(value_quarter) v FROM {s}.eiopa_sq_observation WHERE template = 'S.05.01' "
                  f" AND item_code = 'R0110' AND NOT is_aggregate GROUP BY 1) c JOIN "
                  f"(SELECT reference_period, sum(value_quarter) v FROM {s}.eiopa_sq_observation WHERE template = 'S.05.01' "
                  f" AND item_code = 'R0110' AND is_aggregate GROUP BY 1) e USING (reference_period)", 1.0, "warn"),
        ],
        "kpi_decade_and_hazard_mix": [
            near("k5_2010_2019", f"SELECT insured_share_pct FROM {g}.kpi_decade WHERE period = '2010-2019'", 21.0, 0.1),
            near("k5_2015_2024", f"SELECT insured_share_pct FROM {g}.kpi_decade WHERE period = '2015-2024'", 17.3, 0.1),
            near("k8_de_meteorological", f"SELECT share_of_country_pct FROM {g}.kpi_hazard_mix "
                 f"WHERE country_key = 'DE' AND hazard_key = 'meteorological'", 42.6, 0.1),
        ],
    }


CHECK_TABLE = {"eea_reconciliation": "silver.eiopa_sq_observation", "kpi_decade_and_hazard_mix": "gold.kpi_decade"}


def run_all_checks(spark: SparkSession, cfg: Config) -> list[dict]:
    results = []
    for name, chk in checks(cfg).items():
        table = f"{cfg.catalog}.{CHECK_TABLE[name]}" if name in CHECK_TABLE else gold(cfg, name)
        results += [dict(r, group=name) for r in run_checks(spark, cfg, table, chk)]
    return results


def run(spark: SparkSession, cfg: Config) -> dict:
    counts = merge(spark, cfg)
    run_all_checks(spark, cfg)
    return counts