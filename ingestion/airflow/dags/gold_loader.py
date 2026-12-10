"""
Chargement de Silver (Parquet) dans Postgres, avant les modèles dbt de la couche Gold.

dbt ne sait transformer que des données déjà présentes dans la base : ce module copie
chaque table de lakehouse/silver/ dans le schéma "silver" de la base "warehouse",
ainsi que le rapport qualité silver/_reports/latest.json.

Choix principaux :
- lecture par lots (pyarrow) et envoi par COPY : la mémoire reste faible même pour
  les ~300 000 transactions (budget WSL2 d'environ 6 Go) ;
- rechargement complet (full refresh) à chaque exécution, comme Silver ;
- les types Postgres sont déduits des types Parquet décidés dans Silver, avec une
  table de correspondance explicite : un type inconnu fait échouer le chargement ;
- on ne lit jamais Bronze ni la quarantaine.

Aucune dépendance à Airflow : le module est testable avec pytest.
"""
import io
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.dataset as ds

from bronze_loader import TABLES

SILVER_SCHEMA = "silver"
BATCH_SIZE = 50_000

# Colonnes de partition écrites par Spark dans le nom des dossiers (event_date=2026-01-01).
# On fixe leur type ici pour ne pas le laisser deviner.
PARTITIONS = {"transactions": pa.schema([("event_date", pa.date32())])}


# --------------------------------------------------------------------------
# Fonctions pures (sans base de données)
# --------------------------------------------------------------------------
def pg_type(arrow_type):
    """Type Postgres correspondant à un type Arrow lu dans Silver."""
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return "text"
    if pa.types.is_int32(arrow_type):
        return "integer"
    if pa.types.is_int64(arrow_type):
        return "bigint"
    if pa.types.is_boolean(arrow_type):
        return "boolean"
    if pa.types.is_float64(arrow_type):
        return "double precision"
    if pa.types.is_decimal(arrow_type):
        return f"numeric({arrow_type.precision},{arrow_type.scale})"
    if pa.types.is_date32(arrow_type):
        return "date"
    if pa.types.is_timestamp(arrow_type):
        # Spark écrit en UTC (spark.sql.session.timeZone=UTC) sans fuseau : on garde l'heure telle quelle
        return "timestamp" if arrow_type.tz is None else "timestamptz"
    raise TypeError(f"type Parquet non prévu : {arrow_type}")


def create_table_sql(table, arrow_schema, schema=SILVER_SCHEMA):
    """Ordre CREATE TABLE pour une table Silver, à partir de son schéma Arrow."""
    cols = ",\n  ".join(f'"{f.name}" {pg_type(f.type)}' for f in arrow_schema)
    return f'CREATE TABLE "{schema}"."{table}" (\n  {cols}\n)'


def silver_dataset(lakehouse, table):
    """Table Silver vue comme un seul jeu de données (tous les fichiers, partitions comprises)."""
    path = Path(lakehouse) / "silver" / table
    partitioning = None
    if table in PARTITIONS:
        partitioning = ds.partitioning(PARTITIONS[table], flavor="hive")
    # Les fichiers techniques de Spark (_SUCCESS, .crc) sont ignorés par défaut
    return ds.dataset(str(path), format="parquet", partitioning=partitioning)


def batch_to_csv(batch):
    """Convertit un lot Arrow en CSV (en mémoire) prêt pour COPY. Une valeur nulle donne un champ vide."""
    buf = io.BytesIO()
    pacsv.write_csv(batch, buf, pacsv.WriteOptions(include_header=False))
    buf.seek(0)
    return buf


def flatten_quality_report(report):
    """Aplatit latest.json en deux listes de lignes : une par table, une par raison de rejet."""
    run_at = report["run_at"]
    tables, reasons = [], []
    for table, s in report["tables"].items():
        tables.append((run_at, table, s["rows_bronze"], s["rows_after_dedup"],
                       s["duplicates_removed"], s["rows_silver"], s["rows_rejected"]))
        for reason, n in sorted(s.get("rejected_by_reason", {}).items()):
            reasons.append((run_at, table, reason, n))
    return tables, reasons


def check_silver_ready(lakehouse, tables=TABLES):
    """Échoue si une table Silver ou le rapport qualité manque."""
    lakehouse = Path(lakehouse)
    missing = [t for t in tables if not list((lakehouse / "silver" / t).rglob("*.parquet"))]
    if missing:
        raise FileNotFoundError(
            f"Silver est vide pour : {', '.join(missing)}. Lance d'abord le DAG silver_transformation."
        )
    report = lakehouse / "silver" / "_reports" / "latest.json"
    if not report.exists():
        raise FileNotFoundError(f"rapport qualité absent : {report}")
    return {"silver_dir": str(lakehouse / "silver"), "tables": list(tables)}


# --------------------------------------------------------------------------
# Chargement dans Postgres
# --------------------------------------------------------------------------
def connection_params():
    """Paramètres de connexion lus dans l'environnement (jamais écrits en dur)."""
    return {
        "host": os.environ.get("WAREHOUSE_HOST", "postgres"),
        "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
        "dbname": os.environ.get("WAREHOUSE_DB", "warehouse"),
        "user": os.environ["WAREHOUSE_USER"],
        "password": os.environ["WAREHOUSE_PASSWORD"],
    }


def load_table(conn, lakehouse, table, batch_size=BATCH_SIZE):
    """Recharge une table Silver dans Postgres. Tout se fait dans une transaction :
    en cas d'erreur, l'ancienne version de la table reste en place."""
    dataset = silver_dataset(lakehouse, table)
    rows = 0
    with conn.cursor() as cur:
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{SILVER_SCHEMA}"')
        # CASCADE supprime aussi les vues dbt qui lisent cette table ; dbt les recrée juste après
        cur.execute(f'DROP TABLE IF EXISTS "{SILVER_SCHEMA}"."{table}" CASCADE')
        cur.execute(create_table_sql(table, dataset.schema))
        for batch in dataset.to_batches(batch_size=batch_size):
            if batch.num_rows == 0:
                continue
            cur.copy_expert(f'COPY "{SILVER_SCHEMA}"."{table}" FROM STDIN WITH (FORMAT csv)',
                            batch_to_csv(batch))
            rows += batch.num_rows
    conn.commit()
    return {"table": table, "rows_loaded": rows}


def load_quality_report(conn, lakehouse):
    """Charge latest.json dans silver.quality_report et silver.quality_reject_reasons."""
    path = Path(lakehouse) / "silver" / "_reports" / "latest.json"
    report = json.loads(path.read_text(encoding="utf-8"))
    tables, reasons = flatten_quality_report(report)
    with conn.cursor() as cur:
        cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{SILVER_SCHEMA}"')
        cur.execute(f'DROP TABLE IF EXISTS "{SILVER_SCHEMA}".quality_report CASCADE')
        cur.execute(f'DROP TABLE IF EXISTS "{SILVER_SCHEMA}".quality_reject_reasons CASCADE')
        cur.execute(f"""
            CREATE TABLE "{SILVER_SCHEMA}".quality_report (
              run_at timestamptz, table_name text, rows_bronze bigint, rows_after_dedup bigint,
              duplicates_removed bigint, rows_silver bigint, rows_rejected bigint)""")
        cur.execute(f"""
            CREATE TABLE "{SILVER_SCHEMA}".quality_reject_reasons (
              run_at timestamptz, table_name text, reject_reason text, rows_rejected bigint)""")
        cur.executemany(f'INSERT INTO "{SILVER_SCHEMA}".quality_report VALUES (%s,%s,%s,%s,%s,%s,%s)',
                        tables)
        cur.executemany(f'INSERT INTO "{SILVER_SCHEMA}".quality_reject_reasons VALUES (%s,%s,%s,%s)',
                        reasons)
    conn.commit()
    return {"tables": len(tables), "reject_reasons": len(reasons)}


def load_all(lakehouse, conn=None, tables=TABLES):
    """Charge toutes les tables Silver puis le rapport qualité. Renvoie un résumé."""
    import psycopg2  # import local : les tests sans base n'en ont pas besoin

    own_conn = conn is None
    conn = conn or psycopg2.connect(**connection_params())
    try:
        summary = [load_table(conn, lakehouse, t) for t in tables]
        summary.append({"quality_report": load_quality_report(conn, lakehouse)})
    finally:
        if own_conn:
            conn.close()
    for line in summary:
        print(f"[gold_loader] {line}", flush=True)
    return summary
