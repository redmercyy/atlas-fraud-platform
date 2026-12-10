"""
Logique de la couche Bronze, séparée du DAG pour pouvoir être testée sans Airflow.

Principe de la couche Bronze :
  - on copie les données SOURCE telles qu'elles sont reçues (aucun nettoyage) ;
  - toutes les colonnes restent en texte : on ne "devine" aucun type, on ne perd
    aucun zéro initial (téléphones, CIN) et on garde les formats de date d'origine ;
  - on ajoute des métadonnées d'ingestion (_ingested_at, _source_file, _batch_id) ;
  - l'écriture est idempotente : relancer la même date écrase le même fichier.
"""
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

TABLES = ["customers", "accounts", "merchants", "transactions", "policies", "claims"]
METADATA_COLUMNS = ["_ingested_at", "_source_file", "_batch_id"]


def check_source_files(source_dir, tables=TABLES):
    """Échoue clairement si un fichier source est absent."""
    missing = [t for t in tables if not (Path(source_dir) / f"{t}.csv").is_file()]
    if missing:
        raise FileNotFoundError(
            f"Fichiers sources manquants dans {source_dir} : "
            f"{', '.join(m + '.csv' for m in missing)}. "
            "Lance d'abord le générateur de données."
        )
    return {"source_dir": str(source_dir), "tables": list(tables)}


def load_table_to_bronze(table, source_dir, bronze_dir, ingestion_date, batch_id):
    """Lit un CSV et l'écrit en Parquet dans la couche Bronze. Retourne un compte rendu."""
    source = Path(source_dir) / f"{table}.csv"

    # dtype=str : tout reste en texte. keep_default_na=False : une cellule vide reste
    # une chaîne vide ("") au lieu d'être transformée en valeur nulle : c'est
    # Silver qui décidera quoi faire des valeurs manquantes.
    df = pd.read_csv(source, dtype=str, keep_default_na=False)
    rows_in = len(df)

    df["_ingested_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    df["_source_file"] = source.name
    df["_batch_id"] = batch_id

    out_dir = Path(bronze_dir) / table / f"ingestion_date={ingestion_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    final_path = out_dir / "part-0000.parquet"
    tmp_path = out_dir / ".part-0000.parquet.tmp"

    # Écriture dans un fichier temporaire puis renommage : un lecteur ne voit jamais
    # un fichier à moitié écrit, et relancer la tâche remplace proprement le résultat.
    df.to_parquet(tmp_path, index=False, engine="pyarrow")
    os.replace(tmp_path, final_path)

    return {"table": table, "rows_in": rows_in, "path": str(final_path)}


def validate_bronze(results):
    """Vérifie que chaque fichier Bronze contient autant de lignes que sa source."""
    summary = []
    for r in results:
        pf = pq.ParquetFile(r["path"])
        rows_out = pf.metadata.num_rows
        columns = pf.schema_arrow.names

        if rows_out != r["rows_in"]:
            raise ValueError(
                f"{r['table']} : {r['rows_in']} lignes en source, {rows_out} en Bronze"
            )
        absent = [c for c in METADATA_COLUMNS if c not in columns]
        if absent:
            raise ValueError(f"{r['table']} : colonnes de métadonnées absentes {absent}")

        summary.append({"table": r["table"], "rows": rows_out, "columns": len(columns)})
    return summary
