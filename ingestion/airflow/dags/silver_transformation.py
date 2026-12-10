"""
DAG Silver : lance le job PySpark qui nettoie Bronze, puis contrôle le résultat.

    check_bronze ──► silver_transform ──► validate_silver

Déclenchement manuel pour l'instant (schedule=None).
Quand validate_silver réussit, le Dataset SILVER_DATASET est mis à jour,
ce qui lance automatiquement le DAG gold_transformation.
"""
import json
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

import silver_checks as sc
from atlas_datasets import SILVER_DATASET
from bronze_loader import TABLES

LAKEHOUSE = os.environ.get("LAKEHOUSE_PATH", "/lakehouse")
SPARK_JOBS = os.environ.get("SPARK_JOBS_PATH", "/opt/airflow/spark-jobs")

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _check_bronze():
    return sc.check_bronze_exists(os.path.join(LAKEHOUSE, "bronze"), TABLES)


def _validate_silver():
    with open(os.path.join(LAKEHOUSE, "silver", "_reports", "latest.json"), encoding="utf-8") as f:
        report = json.load(f)
    summary = sc.validate_report(report)
    sc.check_no_clear_pii(LAKEHOUSE, TABLES)
    return summary


with DAG(
    dag_id="silver_transformation",
    description="Bronze vers Silver avec PySpark (nettoyage, quarantaine, pseudonymisation)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    tags=["silver", "spark"],
) as dag:

    check_bronze = PythonOperator(task_id="check_bronze", python_callable=_check_bronze)

    # Le job tourne dans un processus séparé : ses logs et son code de sortie
    # sont ceux de la tâche. La variable PSEUDONYMIZATION_SALT est héritée du conteneur.
    silver_transform = BashOperator(
        task_id="silver_transform",
        bash_command=f"python {SPARK_JOBS}/silver_transform.py --lakehouse {LAKEHOUSE}",
        execution_timeout=timedelta(minutes=20),
    )

    validate_silver = PythonOperator(
        task_id="validate_silver",
        python_callable=_validate_silver,
        outlets=[SILVER_DATASET],  # succès -> déclenche le DAG Gold
    )

    check_bronze >> silver_transform >> validate_silver
