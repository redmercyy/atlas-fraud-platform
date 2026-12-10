"""
Contrôles de la couche Silver, sans Spark (donc testables facilement).

- check_bronze_exists : Bronze contient bien des fichiers Parquet pour chaque table ;
- validate_report     : le rapport du job est cohérent et le taux de rejet acceptable ;
- check_no_clear_pii  : aucune donnée personnelle en clair dans Silver ni en quarantaine.
"""
from pathlib import Path

import pyarrow.parquet as pq

# Colonnes qui ne doivent JAMAIS apparaître en clair après Bronze
FORBIDDEN_COLUMNS = {"first_name", "last_name", "cin", "phone", "email", "iban"}
# La date de naissance brute est tolérée dans la quarantaine des clients (une date mal
# formée doit pouvoir être examinée), mais pas dans Silver, où seule l'année est gardée.
FORBIDDEN_IN_SILVER = FORBIDDEN_COLUMNS | {"birth_date"}


def check_bronze_exists(bronze_dir, tables):
    missing = [t for t in tables if not list((Path(bronze_dir) / t).rglob("*.parquet"))]
    if missing:
        raise FileNotFoundError(
            f"Bronze est vide pour : {', '.join(missing)}. Lance d'abord le DAG bronze_ingestion."
        )
    return {"bronze_dir": str(bronze_dir), "tables": list(tables)}


def validate_report(report, max_reject_rate=0.05):
    """Vérifie la cohérence des comptages et le taux de rejet de chaque table."""
    summary = []
    for table, s in report["tables"].items():
        if s["rows_after_dedup"] != s["rows_silver"] + s["rows_rejected"]:
            raise ValueError(
                f"{table} : {s['rows_after_dedup']} lignes dédupliquées mais "
                f"{s['rows_silver']} valides + {s['rows_rejected']} rejetées"
            )
        if s["rows_silver"] == 0:
            raise ValueError(f"{table} : Silver est vide")
        rate = s["rows_rejected"] / s["rows_after_dedup"]
        if rate > max_reject_rate:
            raise ValueError(f"{table} : taux de rejet {rate:.2%} supérieur à {max_reject_rate:.0%}")
        summary.append({"table": table, "rows_silver": s["rows_silver"],
                        "rejected": s["rows_rejected"], "reject_rate": round(rate, 4)})
    return summary


def _columns_of(folder):
    files = [f for f in Path(folder).rglob("*.parquet")]
    return set(pq.ParquetFile(files[0]).schema_arrow.names) if files else set()


def check_no_clear_pii(lakehouse, tables):
    """Échoue si une colonne personnelle en clair est présente en Silver ou en quarantaine."""
    lakehouse = Path(lakehouse)
    for table in tables:
        silver_bad = _columns_of(lakehouse / "silver" / table) & FORBIDDEN_IN_SILVER
        quarantine_bad = _columns_of(lakehouse / "quarantine" / table) & FORBIDDEN_COLUMNS
        if silver_bad or quarantine_bad:
            raise ValueError(
                f"{table} : données personnelles en clair trouvées "
                f"(silver={sorted(silver_bad)}, quarantaine={sorted(quarantine_bad)})"
            )
    return {"tables_checked": list(tables), "clear_pii_found": False}
