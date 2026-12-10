"""Tests du job Silver (PySpark) et de ses contrôles.

Les tests Spark exigent Java et pyspark ; ils sont ignorés automatiquement s'ils
sont absents. Lancer depuis la racine du projet :
    pytest tests/ -v
"""
import json
import shutil
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
for sub in ("ingestion/airflow/dags", "data/generator", "transform/spark"):
    sys.path.insert(0, str(ROOT / sub))

import bronze_loader as bl  # noqa: E402
import silver_checks as sc  # noqa: E402
import generate_data as gen  # noqa: E402

pyspark = pytest.importorskip("pyspark", reason="pyspark non installé")
if shutil.which("java") is None:
    pytest.skip("Java absent : tests Spark ignorés", allow_module_level=True)

import silver_transform as st  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

SALT = "unit_test_salt_0123456789"


@pytest.fixture(scope="module")
def spark():
    session = st.get_spark("local[2]")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()


def bronze_df(spark, rows, columns):
    """Fabrique une table Bronze : tout en texte, plus les métadonnées d'ingestion."""
    data = [tuple(r) + ("2026-11-29T10:00:00+00:00", "x.csv", "run1") for r in rows]
    return spark.createDataFrame(data, columns + st.META)


# ------------------------------------------------------------------ briques
def test_empty_to_null_and_trim(spark):
    df = spark.createDataFrame([("  a ",), ("",), ("   ",)], ["v"])
    out = df.select(st.empty_to_null(F.col("v")).alias("v")).collect()
    assert [r["v"] for r in out] == ["a", None, None]


def test_parse_timestamp_handles_both_formats_and_garbage(spark):
    df = spark.createDataFrame(
        [("2026-08-01 14:30:12",), ("01/08/2026 14:30",), ("pas une date",)], ["v"])
    out = df.select(st.parse_timestamp(F.col("v")).cast("string").alias("t")).collect()
    assert [r["t"] for r in out] == ["2026-08-01 14:30:12", "2026-08-01 14:30:00", None]


def test_parse_date_handles_both_formats(spark):
    df = spark.createDataFrame([("1990-03-02",), ("02/03/1990",), ("",)], ["v"])
    out = df.select(st.parse_date(F.col("v")).cast("string").alias("d")).collect()
    assert [r["d"] for r in out] == ["1990-03-02", "1990-03-02", None]


def test_pseudonymize_is_deterministic_salted_and_keeps_null(spark):
    df = spark.createDataFrame([("AB123",), ("AB123",), (None,)], "v string")
    a = df.select(st.pseudonymize(F.col("v"), "salt_one_0123456789").alias("h")).collect()
    b = df.select(st.pseudonymize(F.col("v"), "salt_two_0123456789").alias("h")).collect()
    assert a[0]["h"] == a[1]["h"] and len(a[0]["h"]) == 64
    assert a[0]["h"] != b[0]["h"]
    assert a[2]["h"] is None


def test_deduplicate_keeps_latest_ingestion(spark):
    cols = ["k", "v", "_ingested_at", "_source_file", "_batch_id"]
    df = spark.createDataFrame([
        ("1", "old", "2026-11-28T10:00:00+00:00", "x", "r1"),
        ("1", "new", "2026-11-29T10:00:00+00:00", "x", "r2"),
        ("2", "only", "2026-11-28T10:00:00+00:00", "x", "r1"),
    ], cols)
    out = {r["k"]: r["v"] for r in st.deduplicate(df, "k").collect()}
    assert out == {"1": "new", "2": "only"}


def test_deduplicate_does_not_merge_rows_without_key(spark):
    cols = ["k", "v", "_ingested_at", "_source_file", "_batch_id"]
    df = spark.createDataFrame([
        ("", "a", "t", "x", "r"), (None, "b", "t", "x", "r"), ("  ", "c", "t", "x", "r")], cols)
    assert st.deduplicate(df, "k").count() == 3


# ------------------------------------------------------------------ transactions
TX = ["transaction_id", "account_id", "merchant_id", "timestamp", "amount_mad",
      "channel", "country", "is_fraud"]


def test_transactions_valid_and_rejected_with_reasons(spark):
    b = bronze_df(spark, [
        ("T1", "A1", "M1", "2026-08-01 10:00:00", "100.50", "pos", "ma", "0"),     # valide
        ("T2", "A1", "M1", "01/08/2026 10:05", "20", "ONLINE", "FR", "1"),         # valide, autre format
        ("T3", "A1", "", "2026-08-01 10:00:00", "5", "POS", "MA", "0"),            # marchand absent
        ("T4", "A1", "M1", "2026-08-01 10:00:00", "", "POS", "MA", "0"),           # montant absent
        ("T5", "A1", "M1", "2026-08-01 10:00:00", "-9.99", "POS", "MA", "0"),      # montant négatif
        ("T6", "A1", "M1", "n'importe quoi", "9", "POS", "MA", "0"),               # date invalide
        ("T7", "A1", "", "2026-08-01 10:00:00", "", "POS", "MA", "0"),             # deux problèmes
        ("T8", "A1", "M1", "2026-08-01 10:00:00", "9", "POS", "MA", "2"),          # indicateur invalide
        ("T1", "A1", "M1", "2026-08-01 10:00:00", "100.50", "pos", "ma", "0"),     # doublon de T1
    ], TX)
    r = st.build_transactions(b)
    assert r.deduped.count() == 8
    valid = {x["transaction_id"]: x for x in r.valid.collect()}
    assert set(valid) == {"T1", "T2"}
    assert valid["T1"]["channel"] == "POS" and valid["T1"]["country"] == "MA"   # normalisés
    assert str(valid["T1"]["amount_mad"]) == "100.50"
    assert str(valid["T2"]["event_time"]) == "2026-08-01 10:05:00"
    reasons = {x["transaction_id"]: x["reject_reason"] for x in r.rejected.collect()}
    assert reasons["T3"] == "missing_merchant"
    assert reasons["T4"] == "missing_amount"
    assert reasons["T5"] == "non_positive_amount"
    assert reasons["T6"] == "invalid_timestamp"
    assert set(reasons["T7"].split(";")) == {"missing_merchant", "missing_amount"}
    assert reasons["T8"] == "invalid_fraud_flag"


def test_transactions_types(spark):
    b = bronze_df(spark, [("T1", "A1", "M1", "2026-08-01 10:00:00", "1.5", "POS", "MA", "1")], TX)
    schema = dict(st.build_transactions(b).valid.dtypes)
    assert schema["amount_mad"] == "decimal(12,2)"
    assert schema["event_time"] == "timestamp"
    assert schema["event_date"] == "date"
    assert schema["is_fraud"] == "int"


# ------------------------------------------------------------------ customers
CU = ["customer_id", "first_name", "last_name", "birth_date", "cin", "phone",
      "email", "city", "segment", "created_at"]


def test_customers_normalization_and_pseudonymization(spark):
    b = bronze_df(spark, [
        ("C1", "Sara", "Alaoui", "1990-03-02", "ab123456", "+212612345678", "Sara@Example.com",
         "FES ", "Retail", "2020-01-01"),
        ("C2", "Omar", "Tazi", "02/03/1990", "AB123456", "0612345678", "",
         "casablanca", "premium", "2020-01-01"),
        ("C3", "Ali", "Fassi", "pas une date", "X1", "0600000000", "a@b.c", "Rabat", "retail", "2020-01-01"),
    ], CU)
    r = st.build_customers(b, SALT)
    valid = {x["customer_id"]: x for x in r.valid.collect()}
    assert set(valid) == {"C1", "C2"}
    assert valid["C1"]["city"] == "Fes" and valid["C2"]["city"] == "Casablanca"
    assert valid["C1"]["segment"] == "retail"
    assert valid["C1"]["birth_year"] == 1990 and valid["C2"]["birth_year"] == 1990
    # même CIN (casse différente) et même téléphone (format local ou international) : même hachage
    assert valid["C1"]["cin_hash"] == valid["C2"]["cin_hash"]
    assert valid["C1"]["phone_hash"] == valid["C2"]["phone_hash"]
    assert valid["C2"]["email_hash"] is None                     # e-mail vide : NULL, pas de rejet
    assert [x["customer_id"] for x in r.rejected.collect()] == ["C3"]


def test_customers_output_contains_no_clear_pii(spark):
    b = bronze_df(spark, [
        ("C1", "Sara", "Alaoui", "1990-03-02", "AB1", "0612345678", "s@x.com", "Fes", "retail", "2020-01-01"),
        ("C3", "Ali", "Fassi", "invalide", "X1", "0600000000", "a@b.c", "Rabat", "retail", "2020-01-01"),
    ], CU)
    r = st.build_customers(b, SALT)
    for df in (r.valid, r.rejected):
        assert not set(df.columns) & sc.FORBIDDEN_COLUMNS
    assert "birth_date" not in r.valid.columns
    flat = " ".join(str(v) for row in r.valid.collect() + r.rejected.collect() for v in row)
    for secret in ("Alaoui", "AB1", "0612345678", "s@x.com", "Fassi"):
        assert secret not in flat


def test_accounts_iban_is_hashed(spark):
    cols = ["account_id", "customer_id", "iban", "account_type", "opened_at"]
    b = bronze_df(spark, [("A1", "C1", "MA64123", "Courant", "01/02/2020"),
                          ("A2", "", "MA64999", "epargne", "2020-02-01")], cols)
    r = st.build_accounts(b, SALT)
    assert "iban" not in r.valid.columns and "iban_hash" in r.valid.columns
    assert [x["account_id"] for x in r.valid.collect()] == ["A1"]
    assert r.rejected.collect()[0]["reject_reason"] == "missing_customer_id"


def test_policies_and_claims_rules(spark):
    pol = bronze_df(spark, [("P1", "C1", "Auto", "3500.0", "2025-01-01"),
                            ("P2", "C1", "auto", "-5", "2025-01-01")],
                    ["policy_id", "customer_id", "product", "annual_premium_mad", "start_date"])
    r = st.build_policies(pol)
    assert [x["policy_id"] for x in r.valid.collect()] == ["P1"]
    assert r.rejected.collect()[0]["reject_reason"] == "invalid_premium"

    clm = bronze_df(spark, [("S1", "P1", "2026-09-01", "1200", "Clos"),
                            ("S2", "P1", "xx", "1200", "ouvert")],
                    ["claim_id", "policy_id", "claim_date", "claim_amount_mad", "status"])
    r = st.build_claims(clm)
    assert [x["claim_id"] for x in r.valid.collect()] == ["S1"]
    assert r.rejected.collect()[0]["reject_reason"] == "invalid_claim_date"


def test_merchants_risk_level_rule(spark):
    b = bronze_df(spark, [("M1", "n", "Pharmacie", "fes", "LOW"), ("M2", "n", "x", "fes", "extreme")],
                  ["merchant_id", "merchant_name", "category", "city", "risk_level"])
    r = st.build_merchants(b)
    assert [x["merchant_id"] for x in r.valid.collect()] == ["M1"]
    assert r.rejected.collect()[0]["reject_reason"] == "invalid_risk_level"


# ------------------------------------------------------------------ configuration
def test_get_salt_requires_a_long_enough_value(monkeypatch):
    monkeypatch.delenv("PSEUDONYMIZATION_SALT", raising=False)
    with pytest.raises(ValueError, match="PSEUDONYMIZATION_SALT"):
        st.get_salt()
    monkeypatch.setenv("PSEUDONYMIZATION_SALT", "trop_court")
    with pytest.raises(ValueError):
        st.get_salt()
    monkeypatch.setenv("PSEUDONYMIZATION_SALT", "x" * 16)
    assert st.get_salt() == "x" * 16


# ------------------------------------------------------------------ bout en bout
@pytest.fixture(scope="module")
def pipeline(spark, tmp_path_factory):
    """Générateur -> Bronze -> Silver sur un petit jeu de données, réutilisé par les tests."""
    base = tmp_path_factory.mktemp("e2e")
    gen_dir, lake = base / "generated", base / "lakehouse"
    import subprocess
    subprocess.run(
        [sys.executable, str(ROOT / "data/generator/generate_data.py"), "--customers", "300",
         "--transactions", "6000", "--out", str(gen_dir)],
        check=True, capture_output=True)
    results = [bl.load_table_to_bronze(t, gen_dir, lake / "bronze", "2026-11-29", "run1")
               for t in bl.TABLES]
    bl.validate_bronze(results)
    report = st.run(spark, lake, SALT)
    return {"lake": lake, "report": report, "gen": gen_dir}


def test_end_to_end_counts_match_injected_noise(pipeline):
    src = pd.read_csv(pipeline["gen"] / "transactions.csv", dtype=str, keep_default_na=False)
    t = pipeline["report"]["tables"]["transactions"]
    assert t["rows_bronze"] == len(src)
    assert t["rows_after_dedup"] == src["transaction_id"].nunique() == 6000
    assert t["duplicates_removed"] == len(src) - 6000
    assert t["rows_silver"] + t["rows_rejected"] == 6000
    assert 0 < t["rows_rejected"] < 0.03 * 6000
    assert set(t["rejected_by_reason"]) <= {"missing_merchant", "missing_amount", "non_positive_amount"}


def test_end_to_end_silver_is_clean(pipeline):
    silver = pd.read_parquet(pipeline["lake"] / "silver" / "transactions")
    assert silver["transaction_id"].is_unique
    assert silver["event_time"].notna().all()
    assert (silver["amount_mad"].astype(float) > 0).all()
    assert silver["merchant_id"].notna().all()


def test_end_to_end_quarantine_keeps_rejected_rows(pipeline):
    q = pd.read_parquet(pipeline["lake"] / "quarantine" / "transactions")
    t = pipeline["report"]["tables"]["transactions"]
    assert len(q) == t["rows_rejected"]
    assert (q["reject_reason"] != "").all()


def test_end_to_end_checks_pass(pipeline):
    assert sc.validate_report(pipeline["report"])
    tables = list(pipeline["report"]["tables"])
    assert sc.check_no_clear_pii(pipeline["lake"], tables)["clear_pii_found"] is False


def test_end_to_end_is_idempotent(pipeline, spark, tmp_path):
    """Relancer Silver donne le même résultat (on travaille sur une copie du Lakehouse)."""
    lake = tmp_path / "lakehouse_copy"
    shutil.copytree(pipeline["lake"], lake)
    before = pipeline["report"]["tables"]["transactions"]["rows_silver"]
    again = st.run(spark, lake, SALT, tables=["transactions"])
    assert again["tables"]["transactions"]["rows_silver"] == before
    assert len(pd.read_parquet(lake / "silver" / "transactions")) == before


def test_end_to_end_report_file_written(pipeline):
    latest = json.loads((pipeline["lake"] / "silver" / "_reports" / "latest.json").read_text("utf-8"))
    assert set(latest["tables"]) == set(bl.TABLES)


# ------------------------------------------------------------------ contrôles sans Spark
def test_validate_report_detects_inconsistency():
    bad = {"tables": {"t": {"rows_after_dedup": 100, "rows_silver": 90, "rows_rejected": 5}}}
    with pytest.raises(ValueError, match="dédupliquées"):
        sc.validate_report(bad)


def test_validate_report_detects_high_reject_rate():
    bad = {"tables": {"t": {"rows_after_dedup": 100, "rows_silver": 80, "rows_rejected": 20}}}
    with pytest.raises(ValueError, match="taux de rejet"):
        sc.validate_report(bad)


def test_check_bronze_exists_reports_empty_tables(tmp_path):
    (tmp_path / "customers").mkdir()
    with pytest.raises(FileNotFoundError, match="customers"):
        sc.check_bronze_exists(tmp_path, ["customers"])


def test_check_no_clear_pii_detects_leak(tmp_path):
    folder = tmp_path / "silver" / "customers"
    folder.mkdir(parents=True)
    pd.DataFrame({"customer_id": ["C1"], "phone": ["0612345678"]}).to_parquet(folder / "p.parquet")
    with pytest.raises(ValueError, match="clair"):
        sc.check_no_clear_pii(tmp_path, ["customers"])
