"""Tests du chargement Silver -> Postgres (gold_loader), sans Airflow.

Les tests "purs" tournent partout. Le test d'intégration a besoin d'un Postgres de test :
il est ignoré sauf si la variable WAREHOUSE_TEST_DSN est définie, par exemple
    WAREHOUSE_TEST_DSN="host=localhost dbname=warehouse user=atlas password=..."
"""
import json
import os
import sys
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ingestion" / "airflow" / "dags"))
import gold_loader as gl  # noqa: E402

REPORT = {
    "run_at": "2026-12-10T10:00:00+00:00",
    "tables": {
        "transactions": {"rows_bronze": 303, "rows_after_dedup": 300, "duplicates_removed": 3,
                         "rows_silver": 296, "rows_rejected": 4,
                         "rejected_by_reason": {"missing_merchant": 3, "missing_amount": 1}},
        "merchants": {"rows_bronze": 2, "rows_after_dedup": 2, "duplicates_removed": 0,
                      "rows_silver": 2, "rows_rejected": 0, "rejected_by_reason": {}},
    },
}


@pytest.fixture
def lakehouse(tmp_path):
    """Mini Silver au format écrit par Spark : transactions partitionnées par event_date."""
    silver = tmp_path / "silver"
    tx = pa.table({
        "transaction_id": ["T1", "T2", "T3"],
        "event_time": pa.array([1_785_542_400_000_000_000] * 3, pa.timestamp("ns")),
        "amount_mad": pa.array([Decimal("10.50"), None, Decimal("3.00")], pa.decimal128(12, 2)),
        "channel": ["POS", "ONLINE", None],
        "is_fraud": pa.array([0, 1, 0], pa.int32()),
        "event_date": ["2026-08-01", "2026-08-01", "2026-08-02"],
    })
    ds.write_dataset(tx, silver / "transactions", format="parquet",
                     partitioning=["event_date"], partitioning_flavor="hive")
    (silver / "transactions" / "_SUCCESS").write_text("")  # fichier technique de Spark
    (silver / "merchants").mkdir(parents=True)
    pq.write_table(pa.table({"merchant_id": ["M1", "M2"], "risk_level": ["low", "high"]}),
                   silver / "merchants" / "part-0.parquet")
    (silver / "_reports").mkdir()
    (silver / "_reports" / "latest.json").write_text(json.dumps(REPORT), encoding="utf-8")
    return tmp_path


@pytest.mark.parametrize("arrow_type, expected", [
    (pa.string(), "text"),
    (pa.int32(), "integer"),
    (pa.int64(), "bigint"),
    (pa.decimal128(12, 2), "numeric(12,2)"),
    (pa.date32(), "date"),
    (pa.timestamp("ns"), "timestamp"),
    (pa.timestamp("us", tz="UTC"), "timestamptz"),
])
def test_pg_type_mapping(arrow_type, expected):
    assert gl.pg_type(arrow_type) == expected


def test_pg_type_refuses_unknown_types():
    # Les types sont décidés dans Silver : un type imprévu doit faire échouer, pas être deviné
    with pytest.raises(TypeError):
        gl.pg_type(pa.list_(pa.string()))


def test_create_table_sql():
    schema = pa.schema([("merchant_id", pa.string()), ("amount_mad", pa.decimal128(12, 2))])
    sql = gl.create_table_sql("merchants", schema)
    assert sql.startswith('CREATE TABLE "silver"."merchants"')
    assert '"merchant_id" text' in sql and '"amount_mad" numeric(12,2)' in sql


def test_silver_dataset_reads_partition_column_as_date(lakehouse):
    dataset = gl.silver_dataset(lakehouse, "transactions")
    assert dataset.schema.field("event_date").type == pa.date32()
    assert dataset.count_rows() == 3  # le fichier _SUCCESS est ignoré


def test_batch_to_csv_writes_nulls_as_empty_fields(lakehouse):
    table = gl.silver_dataset(lakehouse, "transactions").to_table().sort_by("transaction_id")
    lines = gl.batch_to_csv(table).read().decode().splitlines()
    assert len(lines) == 3                       # pas d'en-tête
    assert lines[1].split(",")[2] == ""          # montant nul -> champ vide -> NULL dans Postgres


def test_flatten_quality_report():
    tables, reasons = gl.flatten_quality_report(REPORT)
    assert len(tables) == 2
    assert tables[0][1:] == ("transactions", 303, 300, 3, 296, 4)
    assert [(r[1], r[2], r[3]) for r in reasons] == [
        ("transactions", "missing_amount", 1), ("transactions", "missing_merchant", 3)]


def test_check_silver_ready(lakehouse):
    assert gl.check_silver_ready(lakehouse, ["transactions", "merchants"])["tables"]
    with pytest.raises(FileNotFoundError, match="claims"):
        gl.check_silver_ready(lakehouse, ["transactions", "claims"])
    (lakehouse / "silver" / "_reports" / "latest.json").unlink()
    with pytest.raises(FileNotFoundError, match="rapport"):
        gl.check_silver_ready(lakehouse, ["transactions"])


@pytest.mark.skipif(not os.environ.get("WAREHOUSE_TEST_DSN"), reason="WAREHOUSE_TEST_DSN non défini")
def test_load_all_into_postgres(lakehouse):
    psycopg2 = pytest.importorskip("psycopg2")
    conn = psycopg2.connect(os.environ["WAREHOUSE_TEST_DSN"])
    try:
        # deux exécutions de suite : le rechargement complet ne doit pas dupliquer les lignes
        for _ in range(2):
            gl.load_all(lakehouse, conn=conn, tables=["transactions", "merchants"])
        with conn.cursor() as cur:
            cur.execute("SELECT count(*), count(amount_mad), min(event_date) FROM silver.transactions")
            assert cur.fetchone() == (3, 2, __import__("datetime").date(2026, 8, 1))
            cur.execute("SELECT sum(rows_rejected) FROM silver.quality_reject_reasons")
            assert cur.fetchone() == (4,)
    finally:
        conn.close()
