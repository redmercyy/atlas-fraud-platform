"""Tests de la logique Bronze (sans Airflow).

Lancer depuis la racine du projet :
    pytest tests/ -v
"""
import sys
from pathlib import Path

import pandas as pd
import pytest
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ingestion" / "airflow" / "dags"))
import bronze_loader as bl  # noqa: E402


@pytest.fixture
def source_dir(tmp_path):
    """Mini jeu de CSV avec les pièges que Bronze doit préserver."""
    src = tmp_path / "source"
    src.mkdir()
    for table in bl.TABLES:
        (src / f"{table}.csv").write_text("id,value\n1,a\n2,b\n", encoding="utf-8")
    (src / "customers.csv").write_text(
        "customer_id,phone,city,birth_date\n"
        "C1,0612345678,Fes,01/08/1990\n"      # zéro initial + date au format jj/mm/aaaa
        "C2,+212700000000,,1985-03-02\n"       # ville vide
        "C2,+212700000000,,1985-03-02\n",      # doublon exact
        encoding="utf-8",
    )
    return src


def test_check_source_files_ok(source_dir):
    assert bl.check_source_files(source_dir)["tables"] == bl.TABLES


def test_check_source_files_reports_missing_files(source_dir):
    (source_dir / "claims.csv").unlink()
    with pytest.raises(FileNotFoundError, match="claims.csv"):
        bl.check_source_files(source_dir)


def test_load_writes_partitioned_parquet(source_dir, tmp_path):
    bronze = tmp_path / "bronze"
    res = bl.load_table_to_bronze("customers", source_dir, bronze, "2026-11-28", "run1")
    expected = bronze / "customers" / "ingestion_date=2026-11-28" / "part-0000.parquet"
    assert Path(res["path"]) == expected and expected.is_file()
    assert res["rows_in"] == 3


def test_bronze_keeps_data_raw(source_dir, tmp_path):
    """Pas de nettoyage : doublons, vides, zéros initiaux et formats d'origine conservés."""
    bronze = tmp_path / "bronze"
    res = bl.load_table_to_bronze("customers", source_dir, bronze, "2026-11-28", "run1")
    df = pd.read_parquet(res["path"])
    assert len(df) == 3                                    # le doublon est conservé
    assert df.loc[0, "phone"] == "0612345678"              # zéro initial conservé
    assert df.loc[0, "birth_date"] == "01/08/1990"         # format d'origine conservé
    assert df.loc[1, "city"] == ""                         # cellule vide conservée
    assert all(df[c].map(type).eq(str).all() for c in ["customer_id", "phone", "city"])


def test_metadata_columns_are_added(source_dir, tmp_path):
    res = bl.load_table_to_bronze("customers", source_dir, tmp_path / "b", "2026-11-28", "run42")
    df = pd.read_parquet(res["path"])
    assert (df["_source_file"] == "customers.csv").all()
    assert (df["_batch_id"] == "run42").all()
    assert df["_ingested_at"].str.endswith("+00:00").all()


def test_load_is_idempotent(source_dir, tmp_path):
    """Relancer la même date ne duplique rien."""
    bronze = tmp_path / "bronze"
    for _ in range(2):
        bl.load_table_to_bronze("customers", source_dir, bronze, "2026-11-28", "run1")
    files = list((bronze / "customers").rglob("*.parquet"))
    assert len(files) == 1
    assert pq.ParquetFile(files[0]).metadata.num_rows == 3
    assert not list((bronze / "customers").rglob("*.tmp"))   # pas de fichier temporaire


def test_new_date_creates_new_partition(source_dir, tmp_path):
    bronze = tmp_path / "bronze"
    bl.load_table_to_bronze("customers", source_dir, bronze, "2026-11-28", "r1")
    bl.load_table_to_bronze("customers", source_dir, bronze, "2026-11-29", "r2")
    assert len(list((bronze / "customers").rglob("*.parquet"))) == 2


def test_validate_bronze_passes(source_dir, tmp_path):
    results = [bl.load_table_to_bronze(t, source_dir, tmp_path / "b", "2026-11-28", "r1")
               for t in bl.TABLES]
    summary = bl.validate_bronze(results)
    assert {s["table"] for s in summary} == set(bl.TABLES)


def test_validate_bronze_detects_row_count_mismatch(source_dir, tmp_path):
    res = bl.load_table_to_bronze("customers", source_dir, tmp_path / "b", "2026-11-28", "r1")
    res["rows_in"] += 1
    with pytest.raises(ValueError, match="customers"):
        bl.validate_bronze([res])


def test_validate_bronze_detects_missing_metadata(tmp_path):
    bad = tmp_path / "bad.parquet"
    pd.DataFrame({"a": ["1"]}).to_parquet(bad)
    with pytest.raises(ValueError, match="métadonnées"):
        bl.validate_bronze([{"table": "x", "rows_in": 1, "path": str(bad)}])


def test_real_generated_data_if_available(tmp_path):
    """Si le générateur a tourné, vérifie que toutes les tables passent en Bronze."""
    generated = ROOT / "data" / "generated"
    if not generated.is_dir():
        pytest.skip("data/generated absent : lance d'abord le générateur")
    bl.check_source_files(generated)
    results = [bl.load_table_to_bronze(t, generated, tmp_path / "b", "2026-11-28", "r1")
               for t in bl.TABLES]
    bl.validate_bronze(results)
