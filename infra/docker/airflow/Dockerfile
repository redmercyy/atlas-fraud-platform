# Image Airflow du projet : image officielle + Java + PySpark (Spark en mode local)
# + les librairies Python dont nos DAGs ont besoin + dbt (couche Gold).
FROM apache/airflow:2.10.5

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# dbt dans son propre environnement virtuel : installé à côté d'Airflow, il pourrait
# changer des versions de librairies dont Airflow dépend. Le DAG Gold appelle /opt/dbt-venv/bin/dbt.
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0

USER airflow
# pyspark doit avoir la même version que le Spark du cluster (3.5.3) si on l'utilise un jour
RUN pip install --no-cache-dir pandas pyarrow pyspark==3.5.3
