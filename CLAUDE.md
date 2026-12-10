# Atlas Fraud Platform

Portfolio data engineering project: a fictional bank-insurer (Atlas Banque & Assurance) wants
near-real-time fraud detection plus clean, traceable, protected data. Everything is a local
prototype on **synthetic data**. Never present the data as real.

Code comments and docs are mostly in French; keep that style unless asked otherwise.

## Architecture (medallion, ELT)

```
data/generated/*.csv ──► Bronze (Airflow + pandas) ──► Silver (PySpark) ──► Gold (dbt, TODO)
                          lakehouse/bronze              lakehouse/silver
                                                        lakehouse/quarantine (rejected rows)
```

- **Bronze**: raw copy as Parquet, ALL columns as text, no cleaning, metadata columns
  `_ingested_at`, `_source_file`, `_batch_id`, partitioned by `ingestion_date`. Idempotent writes.
- **Silver**: dedup, typed columns, validation with quarantine + `reject_reason`, salted SHA-256
  pseudonymization of CIN/phone/email/IBAN, names dropped, only `birth_year` kept.
  Full refresh (overwrite) each run. Native Spark functions only, no Python UDFs.
- **Gold** (not built yet): star schema + KPIs with dbt, probably in the Postgres `warehouse` database.
- **Streaming** (not built yet): Kafka + Spark Structured Streaming fraud rules (velocity, amount,
  foreign country, night, risky merchant) + a simple LightGBM score.

## Layout

| Path | Content |
|---|---|
| `data/generator/generate_data.py` | Synthetic data generator (pandas/numpy, seed 42, injects noise and fraud bursts) |
| `ingestion/airflow/dags/` | DAGs `bronze_ingestion`, `silver_transformation` and their testable logic (`bronze_loader.py`, `silver_checks.py`) |
| `transform/spark/silver_transform.py` | PySpark Silver job |
| `infra/docker/airflow/Dockerfile` | Airflow image with Java 17 and pyspark 3.5.3 |
| `docker-compose.yml`, `.env` | Stack and secrets (`.env` is never committed; `.env.example` is) |
| `tests/` | pytest suite (51 tests) |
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
```

## Decisions and constraints

- Machine: 16 GB RAM, WSL2 limited to about 6 GB. Keep services light; heavy ones go behind Compose profiles.
- MinIO was dropped (its Docker images were withdrawn). The Lakehouse is the local folder `./lakehouse`.
- Spark runs in **local mode inside the Airflow container**. The standalone cluster (`spark-master`,
  `spark-worker`) is optional under the `cluster` profile.
- Airflow tasks hold no logic: put it in plain Python modules that tests can import without Airflow.
- Types are decided deliberately in Silver, never inferred.

## Rules

- Never commit `.env`, `lakehouse/` or `data/generated/`. Never print secrets or the pseudonymization salt.
- Do not run `docker compose down -v`, delete volumes or rewrite Git history without asking.
- Run the test suite before proposing a commit. Add or update tests with every change.
- Small commits with clear messages. Run `git pull` before starting.
- The project owner is learning: explain choices briefly and keep code readable.

## Status and next steps

Done: scoping note, Docker stack, generator, Bronze DAG, Silver job + DAG + checks, tests.
Next: quality checks, Gold with dbt (fact_transaction, dim_client, dim_merchant, dim_date, loss-ratio KPI),
Kafka producer + fraud rules, ML score, Superset dashboard, business case, README, demo video.
