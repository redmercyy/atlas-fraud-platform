"""Tests de structure des DAGs : ils se chargent sans erreur et s'enchaînent comme prévu.

Ces tests ont besoin d'Airflow : ils tournent dans l'image atlas-airflow (commande de
CLAUDE.md) et sont ignorés ailleurs.
"""
import os
from pathlib import Path

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "ingestion" / "airflow" / "dags"

pytest.importorskip("airflow", reason="Airflow non installé : tests des DAGs ignorés")


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models import DagBag
    import sys
    sys.path.insert(0, str(DAGS_DIR))  # comme Airflow, qui ajoute le dossier des DAGs au chemin
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_all_dags_load_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert {"bronze_ingestion", "silver_transformation", "gold_transformation"} <= set(dagbag.dag_ids)


def test_gold_dag_task_order(dagbag):
    dag = dagbag.dags["gold_transformation"]
    assert [t.task_id for t in dag.topological_sort()] == ["check_silver", "load_silver", "dbt_build"]
    assert "dbt build" in dag.get_task("dbt_build").bash_command


def test_gold_runs_after_silver(dagbag):
    from atlas_datasets import SILVER_DATASET
    silver = dagbag.dags["silver_transformation"]
    gold = dagbag.dags["gold_transformation"]
    # Silver publie le Dataset quand ses contrôles réussissent...
    assert SILVER_DATASET in silver.get_task("validate_silver").outlets
    # ... et Gold est planifié sur ce même Dataset
    assert SILVER_DATASET.uri in dict(gold.timetable.dataset_condition.iter_datasets())
