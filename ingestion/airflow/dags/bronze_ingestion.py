"""
DAG Bronze : charge les CSV sources (générés) en Parquet dans lakehouse/bronze.

    check_source_files ──► load_customers    ─┐
                       ├─► load_accounts     ─┤
                       ├─► load_merchants    ─┼──► validate_bronze
                       ├─► load_transactions ─┤
                       ├─► load_policies     ─┤
                       └─► load_claims       ─┘

Déclenchement manuel pour l'instant (schedule=None).
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import bronze_loader as bl

SOURCE_DIR = os.environ.get("GENERATED_DATA_PATH", "/data/generated")
BRONZE_DIR = os.path.join(os.environ.get("LAKEHOUSE_PATH", "/lakehouse"), "bronze")

default_args = {
    "owner": "data-engineering",
    "retries": 2,                          # 2 nouvelles tentatives en cas d'échec
    "retry_delay": timedelta(minutes=1),   # pause entre deux tentatives
}


def _check_source_files():
    return bl.check_source_files(SOURCE_DIR)


def _load_table(table, ds, run_id):
    # ds = date logique du run (AAAA-MM-JJ), run_id = identifiant unique de l'exécution.
    # Airflow les injecte automatiquement car ils figurent dans la signature.
    return bl.load_table_to_bronze(table, SOURCE_DIR, BRONZE_DIR, ds, run_id)


def _validate_bronze(ti):
    # On récupère le compte rendu renvoyé par chacune des tâches de chargement.
    results = ti.xcom_pull(task_ids=[f"load_{t}" for t in bl.TABLES])
    return bl.validate_bronze(results)


with DAG(
    dag_id="bronze_ingestion",
    description="CSV sources vers Parquet (couche Bronze)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,                  # lancé à la main
    catchup=False,
    is_paused_upon_creation=False,  # actif dès qu'Airflow le détecte
    tags=["bronze", "ingestion"],
) as dag:

    check_files = PythonOperator(
        task_id="check_source_files",
        python_callable=_check_source_files,
    )

    load_tasks = [
        PythonOperator(
            task_id=f"load_{table}",
            python_callable=_load_table,
            op_kwargs={"table": table},
        )
        for table in bl.TABLES
    ]

    validate = PythonOperator(
        task_id="validate_bronze",
        python_callable=_validate_bronze,
    )

    check_files >> load_tasks >> validate
