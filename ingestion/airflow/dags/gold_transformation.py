"""
DAG Gold : charge Silver dans Postgres puis construit l'étoile et les KPI avec dbt.

    check_silver ──► load_silver ──► dbt_build

Lancé automatiquement après chaque exécution réussie du DAG silver_transformation
(Dataset SILVER_DATASET), ou à la main depuis l'interface.
Toute la logique est dans gold_loader.py et dans le projet dbt (transform/dbt).
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

import gold_loader as gl
from atlas_datasets import SILVER_DATASET

LAKEHOUSE = os.environ.get("LAKEHOUSE_PATH", "/lakehouse")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_BIN = os.environ.get("DBT_BIN", "/opt/dbt-venv/bin/dbt")

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _check_silver():
    return gl.check_silver_ready(LAKEHOUSE)


def _load_silver():
    return gl.load_all(LAKEHOUSE)


with DAG(
    dag_id="gold_transformation",
    description="Silver vers Gold : chargement dans Postgres puis modèle en étoile et KPI avec dbt",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=[SILVER_DATASET],
    catchup=False,
    is_paused_upon_creation=False,
    tags=["gold", "dbt"],
) as dag:

    check_silver = PythonOperator(task_id="check_silver", python_callable=_check_silver)

    load_silver = PythonOperator(
        task_id="load_silver",
        python_callable=_load_silver,
        execution_timeout=timedelta(minutes=15),
    )

    # "dbt build" construit les modèles ET lance leurs tests, dans l'ordre des dépendances :
    # si un test échoue, les modèles qui en dépendent ne sont pas construits et la tâche échoue.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR}",
        execution_timeout=timedelta(minutes=15),
    )

    check_silver >> load_silver >> dbt_build
