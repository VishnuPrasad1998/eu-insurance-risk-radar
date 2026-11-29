# EU Insurance Risk Radar

An end-to-end data engineering project on public EU insurance data, built on Azure and Azure Databricks and finished with a Power BI report.

It answers three questions:

1. **How much of Europe's climate loss is uninsured?** (the protection gap)
2. **How heavy are climate losses for each insurance market?** (losses against premiums and capital)
3. **Can insurers absorb shocks?** (solvency ratios over time)

It also covers the interest-rate environment insurers work in, and uses LLMs to pull out the risks EIOPA itself writes about in its Financial Stability Report.

Everything runs on an Azure free trial (4 vCPU quota), so the setup stays small on purpose.

## Architecture

```
Public APIs and files
(ECB, Eurostat, EIOPA, EEA)
        │  Azure Data Factory: one parameterised pipeline, ForEach over a source list
        ▼
ADLS Gen2  ── landing container, raw files as downloaded
        │  Unity Catalog volume
        ▼
Azure Databricks (Unity Catalog, catalog risk_radar)
  bronze   raw content per file format (CSV, JSON, Excel, PDF)
  silver   cleaned, typed, one model per source
  gold     star schema + KPI tables
  genai    PDF chunks, embeddings, raw model answers
  lakeflow the ECB path rebuilt as a Lakeflow Declarative Pipeline
        │  Azure Databricks connector (import)
        ▼
Power BI  ── semantic model + 5 report pages
```

ADF runs the whole chain once a day: ingestion first, then the Databricks job. The Databricks side is deployed as a Databricks Asset Bundle from GitHub Actions.

## Data sources

| Source | What | Period |
|---|---|---|
| EEA (CATDAT) | Weather- and climate-related losses per country, total and insured, by hazard | 1980–2024 |
| EIOPA insurance statistics | Solvency, own funds, balance sheet, non-life premiums, claims and expenses per country | 2016 Q1 – 2026 Q2, quarterly |
| EIOPA risk-free rates | Term structures for 41 countries and currencies, 150 maturities, with and without volatility adjustment | two latest month-ends |
| EIOPA Financial Stability Report (June 2026) + statistics note | PDFs, used for the GenAI themes | – |
| ECB | Euro area AAA 10y yield (daily), HICP inflation (monthly) | 2016 – today |
| Eurostat | GDP, population, GDP deflator | yearly |

All of it is public. No data files are stored in this repo.

## How it works

**Ingestion (ADF).** `pl_ingest_http_sources` loops over a list of sources and copies each file into the landing container, using one generic HTTP linked service and binary datasets. Each run lands in `<source>/ingest_date=YYYY-MM-DD/`. The EEA data only changes once a year, so it has its own copy of the pipeline, `pl_ingest_static_sources`, which I run by hand. ADF reaches the storage account with its managed identity.

**Orchestration.** `pl_daily_riskradar` runs at 11:30 (Berlin) on a schedule trigger. It calls the ingestion pipeline, waits for it, and only then starts the Databricks job through a Databricks Job activity. ADF signs in to Databricks with its managed identity, so there's no token to rotate. The job's own schedule is paused in the bundle, so ADF is the only thing that starts it. An Azure Monitor alert sends an email when a pipeline run fails.

![ADF daily run](docs/img/pipeline/adf.jpg)
*`pl_daily_riskradar`: ingestion runs first; the Databricks job starts only once it has succeeded.*

**Bronze → silver → gold (Databricks).** One job with 19 tasks:

- `00_setup_catalog` creates the schemas, volumes and external locations (idempotent).
- `10–13` bronze: one notebook per file format.
- `20–25` silver: one notebook per source (ECB, Eurostat, EIOPA, risk-free rates, climate, documents).
- `30–32` gold: dimensions, facts, then KPI tables.
- `40, 41, 43` GenAI: chunks, embeddings, themes.
- `lakeflow_ecb` + `50_lakeflow_reconcile`: the Lakeflow pipeline and a check that it matches the notebook version.

![rr-pipeline job run](docs/img/pipeline/rr-pipeline-run.jpg)
*One run of `rr-pipeline`: setup, bronze, silver, gold, GenAI and Lakeflow tasks, with their dependencies.*

The notebooks are thin. The logic lives in `src/riskradar/` as plain Python modules, which keeps it testable. Every layer runs data quality checks (primary keys, foreign keys, value ranges, reconciliations against published totals) and fails loudly when one breaks. Writes are `MERGE`s, so reruns don't duplicate anything.

**Gold model.** 8 dimensions, 9 facts and 5 KPI tables:

- Dimensions: country, date, undertaking type, balance sheet item, hazard, ECB series, document, risk theme.
- Facts: solvency, balance sheet, underwriting, climate loss, climate loss by hazard, macro, risk-free curves, market series, risk themes.
- KPI tables: per country and year, per country and quarter, per decade, hazard mix, rates per month.

The KPI definitions (K1–K20) come from a catalogue written before any code.

**GenAI.**

- The two EIOPA PDFs are split into 355 page-bound chunks and embedded with `databricks-gte-large-en`.
- Three open-weight models (Qwen 3.5 122B, GPT OSS 120B, Llama 3.3 70B) each tag every chunk with risk themes, a severity and the countries named, through `ai_query` on Foundation Model APIs.
- A theme is kept only when at least 2 of the 3 models agree.
- Every evidence quote is checked word for word against the source text. Quotes that don't match are dropped.

The result is `gold.fact_risk_theme`: 244 rows (page × theme × country) across 11 themes. Each theme links back to one of the KPIs.

**Lakeflow.** The ECB path is also built as a Lakeflow Spark Declarative Pipeline (serverless):

- Auto Loader for ingestion.
- Expectations instead of hand-written checks.
- `AUTO CDC` for SCD type 1 and type 2 tables.

Notebook 50 checks that its output matches the notebook version exactly (same row count, no differing rows).

![Lakeflow pipeline](docs/img/pipeline/rr-lakeflow-ecb.jpg)
*`rr-lakeflow-ecb`: Auto Loader feeds two bronze streaming tables, a typed view feeds the SCD1 and SCD2 tables, and a materialized view aggregates by month.*

## Power BI report

The project lives in [`powerbi/`](powerbi/) as a Power BI Project (TMDL model, PBIR report).

The model has:

- 22 gold tables
- 30 one-directional relationships
- 56 measures

The ratio measures are built so they stay correct at any filter: ratios of sums, only country-years where both parts exist, and solvency values taken at the last quarter in range.

Two DAX test queries compare every KPI measure with the gold KPI tables row by row. Result: **0 differences** across 2,909 country-year and country-quarter rows.

| Page | Question |
|---|---|
| ![Q1](docs/img/powerbi/q1_climate_gap.png) | **Q1 · How much of Europe's climate loss is uninsured?** |
| ![Q2](docs/img/powerbi/q2_cat_burden.png) | **Q2 · How heavy are climate losses for each insurance market?** |
| ![Q3](docs/img/powerbi/q3_solvency.png) | **Q3 · Can insurers absorb shocks?** |
| ![Rates](docs/img/powerbi/rates.png) | **Rates ·** EIOPA risk-free curves, ECB AAA yield, inflation |
| ![Risk themes](docs/img/powerbi/risk_themes.png) | **Risk themes ·** what EIOPA flags, with verbatim evidence (GenAI, 2-of-3 vote) |

## Repository layout

```
.github/workflows/  ci.yml: pytest + bundle validate on every PR
                    deploy.yml: bundle deploy on merge to master
                    secret-scan.yml: gitleaks + identifier check over all commits
                    cleanup-runs.yml: deletes old workflow runs (manual)
conf/               env.example.json (template; real values stay local)
src/riskradar/      Python modules: parsers, silver/gold builders, DQ checks, GenAI
src/notebooks/      one thin notebook per job task
src/pipelines/      Lakeflow pipeline source
resources/          bundle resources: the job and the Lakeflow pipeline
tests/              pytest (40 tests, no Spark cluster needed)
powerbi/            Power BI Project
docs/img/powerbi/   report screenshots
databricks.yml      bundle definition
```

The ADF pipelines aren't in this repo. The factory isn't connected to Git, and I keep an ARM export of it locally.

## CI/CD and security

- **Pull requests** run two checks, `test` (pytest) and `validate` (`databricks bundle validate`). A ruleset on `master` makes both required.
- **Merging to `master`** deploys the bundle to the workspace. GitHub Actions logs in as a dedicated service principal using OAuth.
- **No secrets or environment values in Git.** Locally they live in `conf/env.dev.json`, which is git-ignored. In CI they come from secrets on the GitHub environment `prod`. Only the Spark version is a plain variable, because variables show up unmasked in Actions logs.
- **Secret scanning.** `secret-scan` runs gitleaks on every PR and push to `master`. It also searches every commit for a list of workspace and Azure identifiers that's kept in a GitHub secret, not in the repo. GitHub's own secret scanning and push protection are on as well.
- **Data and caches stay out of Git.** Power BI's data cache and local settings are git-ignored. The committed Power BI connection parameters are placeholders.
- **Storage access without keys.** Shared key access is turned off on the storage account. ADF uses its managed identity. Databricks goes through an Access Connector and Unity Catalog external locations.

## Running it yourself

You need an Azure subscription, an Azure Databricks workspace with Unity Catalog, a storage account and a GitHub repo.

1. Create the storage account with containers `landing` and `lake`, and an ADF instance. Give ADF's managed identity *Storage Blob Data Contributor* on the account.
2. Build `pl_ingest_http_sources` and `pl_ingest_static_sources` in ADF and run both once to fill `landing`.
3. In Databricks, create an Access Connector and a storage credential, then copy `conf/env.example.json` to `conf/env.dev.json` and fill in your values.
4. Create a service principal for CI and add these to a GitHub environment called `prod`:
   - variables: `SPARK_VERSION`
   - secrets: `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`, `STORAGE_ACCOUNT`, `STORAGE_CREDENTIAL`, `OWNER_USER`
5. Merge to `master` (or run `databricks bundle deploy -t prod` yourself), then run the job `rr-pipeline` once.
6. Open `powerbi/risk-radar-pbi.pbip` in Power BI Desktop. Under **Transform data → Edit parameters**, set `DatabricksHost` (workspace hostname, no `https://`) and `DatabricksHttpPath` (from the cluster's JDBC/ODBC tab). Sign in with Microsoft Entra ID and refresh.
7. To schedule it, give ADF's managed identity *Contributor* on the Databricks workspace (this makes it a workspace admin). Add an Azure Databricks linked service that uses the managed identity, then build `pl_daily_riskradar` (Execute Pipeline → Databricks Job) with a daily schedule trigger.

Run the tests locally with:

```
pip install -r requirements-dev.txt
pytest
```

## Data sources and disclaimer

- **EEA:** Economic losses from weather- and climate-related extremes (CATDAT). Source: European Environment Agency, CC BY 4.0.
- **EIOPA:** Insurance statistics, risk-free interest rate term structures, Financial Stability Report. Source: EIOPA - European Insurance and Occupational Pensions Authority.
- **ECB:** AAA euro area yield curve, HICP. Source: ECB statistics.
- **Eurostat:** GDP, population, GDP deflator. Source: Eurostat.

The data was downloaded from these public sources and transformed (cleaned, combined, recalculated) for this project. KPIs, ratios and converted rates are my own calculations and are not official statistics. This is a personal learning project. It is not affiliated with or endorsed by the EEA, EIOPA, ECB, Eurostat or any other EU body, and the publishers bear no responsibility for its content.
