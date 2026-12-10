# Atlas Fraud Platform

Portfolio data engineering project: a fictional bank-insurer (Atlas Banque & Assurance) wants
near-real-time fraud detection plus clean, traceable, protected data. Everything is a local
prototype on **synthetic data**. Never present the data as real.

Code comments and docs are mostly in French; keep that style unless asked otherwise.

## Architecture (medallion, ELT)

```
data/generated/*.csv ──► Bronze (Airflow + pandas) ──► Silver (PySpark) ──► Gold (pyarrow COPY + dbt)
                          lakehouse/bronze              lakehouse/silver     Postgres `warehouse`:
                                                        lakehouse/quarantine   silver / staging / gold schemas
```

- **Bronze**: raw copy as Parquet, ALL columns as text, no cleaning, metadata columns
  `_ingested_at`, `_source_file`, `_batch_id`, partitioned by `ingestion_date`. Idempotent writes.
- **Silver**: dedup, typed columns, validation with quarantine + `reject_reason`, salted SHA-256
  pseudonymization of CIN/phone/email/IBAN, names dropped, only `birth_year` kept.
  Full refresh (overwrite) each run. Native Spark functions only, no Python UDFs.
- **Gold**: in the Postgres `warehouse` database. `gold_loader.py` copies each Silver table (pyarrow batches of
  50k rows + `COPY`, full refresh, about 270 MB RAM) and `silver/_reports/latest.json` into schema `silver`.
  dbt (`transform/dbt`) builds views in `staging` and tables in `gold`: `dim_client`, `dim_account`,
  `dim_merchant`, `dim_date`, `fact_transaction`, `fact_claim`, `kpi_fraud_daily`, `kpi_fraud_breakdown`,
  `kpi_loss_ratio`, `kpi_data_quality`, `kpi_data_quality_reasons`. No personal data in staging or gold,
  not even hashed (dbt test `assert_no_clear_pii_in_gold`).
- **Streaming** (not built yet): Kafka + Spark Structured Streaming fraud rules (velocity, amount,
  foreign country, night, risky merchant) + a simple LightGBM score.

## Layout

| Path | Content |
|---|---|
| `data/generator/generate_data.py` | Synthetic data generator (pandas/numpy, seed 42, injects noise and fraud bursts) |
| `ingestion/airflow/dags/` | DAGs `bronze_ingestion`, `silver_transformation`, `gold_transformation` and their testable logic (`bronze_loader.py`, `silver_checks.py`, `gold_loader.py`); `atlas_datasets.py` holds the Silver Dataset that triggers Gold |
| `transform/spark/silver_transform.py` | PySpark Silver job |
| `transform/dbt/` | dbt project for Gold (`models/staging`, `models/marts`, `models/kpi`, singular tests in `tests/`); `profiles.yml` reads `WAREHOUSE_*` env vars |
| `infra/docker/airflow/Dockerfile` | Airflow image with Java 17, pyspark 3.5.3 and dbt 1.12 (dbt-postgres) in its own venv `/opt/dbt-venv` |
| `docker-compose.yml`, `.env` | Stack and secrets (`.env` is never committed; `.env.example` is) |
| `tests/` | pytest suite (68 tests: 67 pass + 1 Postgres integration test skipped unless `WAREHOUSE_TEST_DSN` is set; DAG tests need Airflow, so run in the image) |
| `docs/cadrage.md` | Scoping note; `docs/adr/` for decision records |

## Commands (Windows `cmd`, run from the project root)

```bat
docker compose --profile batch up -d --build        :: start Postgres + Airflow (UI http://localhost:8080)
docker compose --profile batch ps
docker compose logs --tail 50 airflow-scheduler
docker compose --profile batch down                 :: stop, data kept. NEVER add -v without asking

:: generate data (no local Python needed)
docker run --rm -v "%cd%":/work -w /work python:3.11-slim sh -c "pip install -q -r data/generator/requirements.txt && python data/generator/generate_data.py"

:: tests (Spark tests need Java, so run them in the Airflow image)
docker run --rm -v "%cd%":/work -w /work --entrypoint bash atlas-airflow:2.10.5 -c "pip install -q pytest && python -m pytest tests -q -p no:cacheprovider"

:: Gold by hand (the DAG gold_transformation does this automatically after Silver)
docker compose exec airflow-scheduler /opt/dbt-venv/bin/dbt build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
docker compose exec postgres psql -U atlas -d warehouse -c "select * from gold.kpi_loss_ratio"
```

## Decisions and constraints

- Machine: 16 GB RAM, WSL2 limited to about 6 GB. Keep services light; heavy ones go behind Compose profiles.
- MinIO was dropped (its Docker images were withdrawn). The Lakehouse is the local folder `./lakehouse`.
- Spark runs in **local mode inside the Airflow container**. The standalone cluster (`spark-master`,
  `spark-worker`) is optional under the `cluster` profile.
- Airflow tasks hold no logic: put it in plain Python modules that tests can import without Airflow.
- Types are decided deliberately in Silver, never inferred. `gold_loader.pg_type` maps them explicitly and fails on
  an unknown type.
- Gold runs after Silver through an Airflow Dataset (`validate_silver` outlet), not a fixed schedule.
- dbt stays in its own venv (installing it next to Airflow breaks Airflow's pinned libraries). The dbt project is
  mounted read-only; `DBT_TARGET_PATH` / `DBT_LOG_PATH` point to `/tmp/dbt`. No dbt packages (no `dbt deps`).
- Loss ratio simplification: non-rejected claims of the observed period ÷ annual premiums of all policies
  (no earned-premium proration). "Amount at risk" = total of transactions labelled fraud, until fraud rules exist.

## Rules

- Never commit `.env`, `lakehouse/` or `data/generated/`. Never print secrets or the pseudonymization salt.
- Do not run `docker compose down -v`, delete volumes or rewrite Git history without asking.
- Run the test suite before proposing a commit. Add or update tests with every change.
- Small commits with clear messages. Run `git pull` before starting.
- The project owner is learning: explain choices briefly and keep code readable.

## Status and next steps

Done and verified on the owner's PC: scoping note, Docker stack, generator, Bronze DAG, Silver job + DAG + checks,
51 tests. The Silver DAG ran successfully in Airflow.

Gold (branch `gold-layer`): loader, dbt star schema + KPIs (99 dbt models/tests pass), DAG `gold_transformation`.
Verified in a cloud sandbox (Airflow 2.10.5 `dags test`, dbt in the image's venv), not yet on the owner's PC.
Gold reference numbers: `fact_transaction` 297,607 rows, 1,491 frauds (0.50 %), amount at risk 3.62 M MAD;
fraud only abroad; loss ratio auto 0.09, habitation 0.46, total 0.15; transactions rejection rate 0.80 %.

Reference numbers (seeded generator, `transactions`): 300,000 unique rows, 297,607 valid in Silver,
2,393 quarantined (1,500 missing merchant, 600 missing amount, 300 non-positive amount), about 1,500 frauds.

Known behaviours (not bugs):
- Bronze keeps one partition per ingestion date. Running the DAG on two different days stores the data twice;
  Silver deduplicates by key and keeps the latest ingestion. `rows_bronze` in `latest.json` can therefore be a multiple
  of the source row count.
- Silver needs `PSEUDONYMIZATION_SALT` (16+ characters, no spaces) in `.env`. Do not change it once data has been produced.

Next: Gold roles/grants (fraud analyst, auditor), then quality checks, Kafka producer + fraud rules, ML score, Superset dashboard,
business case, README, demo video.

## Gold layer brief (done, kept for reference)

- Inputs: `lakehouse/silver/*` (Parquet, typed, pseudonymized). Do not read Bronze or the quarantine for business tables.
- Target: propose where Gold lives (default idea: Postgres database `warehouse`, which already exists) and how Silver
  Parquet is loaded into it. Keep memory use low (WSL2 budget about 6 GB).
- Star schema: `fact_transaction`, `fact_claim`, `dim_client`, `dim_merchant`, `dim_account`, `dim_date`.
- KPIs: fraud rate, amount at risk, fraud by channel/country/merchant risk, loss ratio (claims / premiums), data quality
  rejection rate from `silver/_reports/latest.json`.
- dbt tests on keys, relationships, accepted values and not-null. No clear personal data in Gold.
- Orchestrate with a new Airflow DAG `gold_transformation` that runs after Silver. Keep logic out of the DAG file.
- Workflow: propose a plan first and wait for approval; small commits on a branch (`gold-layer`); explain each choice
  in two sentences; never print `.env`.
