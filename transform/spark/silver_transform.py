"""
Couche Silver : nettoyage des tables Bronze avec PySpark.

Pour chaque table, le job :
  1. lit TOUTES les partitions de Bronze et garde une seule ligne par clé
     (la plus récemment ingérée) : déduplication ;
  2. trim les textes, transforme les cellules vides en valeurs nulles (NULL) ;
  3. convertit les types : dates (deux formats d'entrée), montants, indicateurs ;
  4. applique des règles de validation : une ligne qui en viole une est écartée
     vers la QUARANTAINE avec la raison du rejet (rien n'est supprimé en silence) ;
  5. pseudonymise les données personnelles (hachage salé) et supprime les valeurs
     en clair, y compris dans la quarantaine ;
  6. écrit Silver (Parquet typé) et un rapport JSON de qualité.

Silver est reconstruit en entier à chaque exécution (écrasement) : relancer le job
donne le même résultat. Aucune fonction Python définie par l'utilisateur (UDF) :
uniquement des fonctions Spark natives, plus rapides et indépendantes de la version
de Python des workers.

Usage :
    PSEUDONYMIZATION_SALT=<chaîne de 16+ caractères> python silver_transform.py --lakehouse /lakehouse
"""
import argparse
import json
import os
import sys
from collections import namedtuple
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

TS_FORMATS = ["yyyy-MM-dd HH:mm:ss", "dd/MM/yyyy HH:mm"]
DATE_FORMATS = ["yyyy-MM-dd", "dd/MM/yyyy"]
META = ["_ingested_at", "_source_file", "_batch_id"]
MIN_SALT_LENGTH = 16

# deduped : table dédupliquée | valid : lignes valides typées | rejected : quarantaine
Result = namedtuple("Result", ["deduped", "valid", "rejected"])


# --------------------------------------------------------------------------
# Briques réutilisables
# --------------------------------------------------------------------------
def empty_to_null(col):
    """Supprime les espaces autour du texte ; une cellule vide devient NULL."""
    trimmed = F.trim(col)
    return F.when(trimmed == "", F.lit(None).cast("string")).otherwise(trimmed)


def clean(df, columns):
    for c in columns:
        df = df.withColumn(c, empty_to_null(F.col(c)))
    return df


def parse_timestamp(col, formats=TS_FORMATS):
    """Essaie chaque format dans l'ordre et garde le premier qui fonctionne."""
    return F.coalesce(*[F.to_timestamp(col, f) for f in formats])


def parse_date(col, formats=DATE_FORMATS):
    return F.coalesce(*[F.to_date(col, f) for f in formats])


def pseudonymize(col, salt):
    """Hachage SHA-256 salé. Une valeur NULL reste NULL."""
    return F.sha2(F.concat(F.lit(salt), col), 256)


def deduplicate(df, key):
    """Garde, pour chaque clé, la ligne la plus récemment ingérée.

    Les lignes dont la clé est vide ne sont PAS fusionnées entre elles : elles sont
    conservées pour être rejetées ensuite avec une raison explicite.
    """
    k = empty_to_null(F.col(key))
    partition_key = F.coalesce(
        k, F.concat(F.lit("__null_key_"), F.monotonically_increasing_id().cast("string"))
    )
    w = Window.partitionBy(partition_key).orderBy(
        F.col("_ingested_at").desc(), F.col("_batch_id").desc()
    )
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def with_reject_reason(df, rules):
    """Ajoute reject_reason : raisons séparées par ';', ou chaîne vide si la ligne est valide."""
    return df.withColumn(
        "reject_reason", F.concat_ws(";", *[F.when(cond, F.lit(reason)) for reason, cond in rules])
    )


def finish(deduped, rules, valid_cols, reject_cols):
    classified = with_reject_reason(deduped, rules)
    valid = classified.filter(F.col("reject_reason") == "").select(*valid_cols, *META)
    rejected = classified.filter(F.col("reject_reason") != "").select(
        *reject_cols, "reject_reason", *META
    )
    return Result(deduped, valid, rejected)


# --------------------------------------------------------------------------
# Une fonction par table
# --------------------------------------------------------------------------
def build_transactions(bronze, salt=None):
    cols = ["transaction_id", "account_id", "merchant_id", "timestamp",
            "amount_mad", "channel", "country", "is_fraud"]
    df = clean(deduplicate(bronze, "transaction_id"), cols)
    df = (df
          .withColumn("event_time", parse_timestamp(F.col("timestamp")))
          .withColumn("amount", F.col("amount_mad").cast("decimal(12,2)")))
    rules = [
        ("missing_account", F.col("account_id").isNull()),
        ("missing_merchant", F.col("merchant_id").isNull()),
        ("invalid_timestamp", F.col("event_time").isNull()),
        ("missing_amount", F.col("amount").isNull()),
        ("non_positive_amount", F.col("amount") <= 0),
        ("invalid_fraud_flag", F.col("is_fraud").isNull() | ~F.col("is_fraud").isin("0", "1")),
    ]
    valid_cols = [
        "transaction_id", "account_id", "merchant_id", "event_time",
        F.to_date("event_time").alias("event_date"),
        F.col("amount").alias("amount_mad"),
        F.upper("channel").alias("channel"),
        F.upper("country").alias("country"),
        F.col("is_fraud").cast("int").alias("is_fraud"),
    ]
    return finish(df, rules, valid_cols, cols)


def build_customers(bronze, salt):
    cols = ["customer_id", "first_name", "last_name", "birth_date", "cin", "phone",
            "email", "city", "segment", "created_at"]
    df = clean(deduplicate(bronze, "customer_id"), cols)
    phone = F.regexp_replace(F.regexp_replace(F.col("phone"), r"[\s.\-]", ""), r"^0", "+212")
    df = (df
          .withColumn("birth", parse_date(F.col("birth_date")))
          .withColumn("created", parse_date(F.col("created_at")))
          .withColumn("cin_hash", pseudonymize(F.upper("cin"), salt))
          .withColumn("phone_hash", pseudonymize(phone, salt))
          .withColumn("email_hash", pseudonymize(F.lower("email"), salt)))
    rules = [
        ("missing_customer_id", F.col("customer_id").isNull()),
        ("invalid_birth_date", F.col("birth").isNull()),
    ]
    # Minimisation des données : on garde l'année de naissance (utile comme variable),
    # on supprime les noms, et les identifiants personnels ne subsistent que hachés.
    valid_cols = [
        "customer_id",
        F.year("birth").alias("birth_year"),
        F.initcap(F.lower("city")).alias("city"),
        F.lower("segment").alias("segment"),
        F.col("created").alias("created_at"),
        "cin_hash", "phone_hash", "email_hash",
    ]
    reject_cols = ["customer_id", "birth_date", "city", "segment", "created_at",
                   "cin_hash", "phone_hash", "email_hash"]
    return finish(df, rules, valid_cols, reject_cols)


def build_accounts(bronze, salt):
    cols = ["account_id", "customer_id", "iban", "account_type", "opened_at"]
    df = clean(deduplicate(bronze, "account_id"), cols)
    df = (df
          .withColumn("opened", parse_date(F.col("opened_at")))
          .withColumn("iban_hash", pseudonymize(F.upper("iban"), salt)))
    rules = [
        ("missing_account_id", F.col("account_id").isNull()),
        ("missing_customer_id", F.col("customer_id").isNull()),
        ("invalid_opened_at", F.col("opened").isNull()),
    ]
    valid_cols = ["account_id", "customer_id", F.lower("account_type").alias("account_type"),
                  F.col("opened").alias("opened_at"), "iban_hash"]
    reject_cols = ["account_id", "customer_id", "account_type", "opened_at", "iban_hash"]
    return finish(df, rules, valid_cols, reject_cols)


def build_merchants(bronze, salt=None):
    cols = ["merchant_id", "merchant_name", "category", "city", "risk_level"]
    df = clean(deduplicate(bronze, "merchant_id"), cols)
    rules = [
        ("missing_merchant_id", F.col("merchant_id").isNull()),
        ("invalid_risk_level", F.col("risk_level").isNull()
         | ~F.lower("risk_level").isin("low", "medium", "high")),
    ]
    valid_cols = ["merchant_id", "merchant_name", "category",
                  F.initcap(F.lower("city")).alias("city"),
                  F.lower("risk_level").alias("risk_level")]
    return finish(df, rules, valid_cols, cols)


def build_policies(bronze, salt=None):
    cols = ["policy_id", "customer_id", "product", "annual_premium_mad", "start_date"]
    df = clean(deduplicate(bronze, "policy_id"), cols)
    df = (df
          .withColumn("premium", F.col("annual_premium_mad").cast("decimal(12,2)"))
          .withColumn("start", parse_date(F.col("start_date"))))
    rules = [
        ("missing_policy_id", F.col("policy_id").isNull()),
        ("missing_customer_id", F.col("customer_id").isNull()),
        ("invalid_premium", F.col("premium").isNull() | (F.col("premium") <= 0)),
        ("invalid_start_date", F.col("start").isNull()),
    ]
    valid_cols = ["policy_id", "customer_id", F.lower("product").alias("product"),
                  F.col("premium").alias("annual_premium_mad"),
                  F.col("start").alias("start_date")]
    return finish(df, rules, valid_cols, cols)


def build_claims(bronze, salt=None):
    cols = ["claim_id", "policy_id", "claim_date", "claim_amount_mad", "status"]
    df = clean(deduplicate(bronze, "claim_id"), cols)
    df = (df
          .withColumn("amount", F.col("claim_amount_mad").cast("decimal(14,2)"))
          .withColumn("claim_dt", parse_date(F.col("claim_date"))))
    rules = [
        ("missing_claim_id", F.col("claim_id").isNull()),
        ("missing_policy_id", F.col("policy_id").isNull()),
        ("invalid_amount", F.col("amount").isNull() | (F.col("amount") <= 0)),
        ("invalid_claim_date", F.col("claim_dt").isNull()),
    ]
    valid_cols = ["claim_id", "policy_id", F.col("claim_dt").alias("claim_date"),
                  F.col("amount").alias("claim_amount_mad"), F.lower("status").alias("status")]
    return finish(df, rules, valid_cols, cols)


BUILDERS = {
    "customers": build_customers,
    "accounts": build_accounts,
    "merchants": build_merchants,
    "transactions": build_transactions,
    "policies": build_policies,
    "claims": build_claims,
}
PARTITION_BY = {"transactions": "event_date"}


# --------------------------------------------------------------------------
# Exécution
# --------------------------------------------------------------------------
def get_salt():
    salt = os.environ.get("PSEUDONYMIZATION_SALT", "")
    if len(salt) < MIN_SALT_LENGTH:
        raise ValueError(
            f"La variable d'environnement PSEUDONYMIZATION_SALT doit contenir au moins "
            f"{MIN_SALT_LENGTH} caractères (ajoute-la dans ton fichier .env)."
        )
    return salt


def get_spark(master=None):
    master = master or os.environ.get("SPARK_MASTER", "local[2]")
    builder = (
        SparkSession.builder.master(master)
        .appName("atlas-silver")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        # UTC : les dates calculées ne dépendent pas du fuseau de la machine
        .config("spark.sql.session.timeZone", "UTC")
        # une date illisible donne NULL au lieu de faire échouer le job
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
    )
    driver_host = os.environ.get("SPARK_DRIVER_HOST")  # utile seulement avec un vrai cluster
    if driver_host:
        builder = builder.config("spark.driver.host", driver_host).config(
            "spark.driver.bindAddress", "0.0.0.0")
    return builder.getOrCreate()


def run(spark, lakehouse, salt, tables=None):
    lakehouse = Path(lakehouse)
    tables = tables or list(BUILDERS)
    report = {"run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "tables": {}}

    for table in tables:
        bronze = spark.read.parquet(str(lakehouse / "bronze" / table))
        result = BUILDERS[table](bronze, salt)

        bronze_n = bronze.count()
        deduped_n = result.deduped.count()
        valid = result.valid.persist()
        rejected = result.rejected.persist()
        valid_n = valid.count()
        rejected_n = rejected.count()
        reasons = {
            r["reason"]: r["n"]
            for r in rejected.select(F.explode(F.split("reject_reason", ";")).alias("reason"))
            .groupBy("reason").agg(F.count("*").alias("n")).collect()
        }

        to_write = valid
        writer_args = {}
        if table in PARTITION_BY:
            to_write = valid.repartition(PARTITION_BY[table])
            writer_args["partitionBy"] = PARTITION_BY[table]
        to_write.write.mode("overwrite").parquet(str(lakehouse / "silver" / table), **writer_args)
        rejected.coalesce(1).write.mode("overwrite").parquet(str(lakehouse / "quarantine" / table))
        valid.unpersist()
        rejected.unpersist()

        report["tables"][table] = {
            "rows_bronze": bronze_n,
            "rows_after_dedup": deduped_n,
            "duplicates_removed": bronze_n - deduped_n,
            "rows_silver": valid_n,
            "rows_rejected": rejected_n,
            "rejected_by_reason": reasons,
        }
        print(f"[silver] {table:<13} bronze={bronze_n:>8,} dedup={deduped_n:>8,} "
              f"silver={valid_n:>8,} rejected={rejected_n:>6,}", flush=True)

    reports_dir = lakehouse / "silver" / "_reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(report, indent=2, ensure_ascii=False)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    (reports_dir / f"run_{stamp}.json").write_text(payload, encoding="utf-8")
    (reports_dir / "latest.json").write_text(payload, encoding="utf-8")
    return report


def main(argv=None):
    p = argparse.ArgumentParser(description="Job Silver : Bronze vers Silver (PySpark)")
    p.add_argument("--lakehouse", default=os.environ.get("LAKEHOUSE_PATH", "/lakehouse"))
    p.add_argument("--tables", nargs="*", choices=list(BUILDERS), help="par défaut : toutes")
    args = p.parse_args(argv)

    salt = get_salt()
    spark = get_spark()
    try:
        run(spark, args.lakehouse, salt, args.tables)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
