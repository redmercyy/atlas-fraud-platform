"""
Datasets Airflow partagés entre DAGs.

Un Dataset est une « étiquette » : quand une tâche qui le déclare en sortie (outlets)
réussit, Airflow lance automatiquement les DAGs planifiés sur ce Dataset.
Ici : la fin réussie du DAG Silver déclenche le DAG Gold.
"""
from airflow.datasets import Dataset

SILVER_DATASET = Dataset("file:///lakehouse/silver")
