"""Affiche un aperçu d'un fichier ou dossier Parquet.

Usage :
    python scripts/inspect_parquet.py lakehouse/bronze/transactions
"""
import sys

import pandas as pd

if len(sys.argv) != 2:
    sys.exit("Usage : python scripts/inspect_parquet.py <chemin>")

df = pd.read_parquet(sys.argv[1])
pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 30)

print(f"Lignes : {len(df):,} | Colonnes : {df.shape[1]}\n")
print("Types :")
print(df.dtypes.to_string(), "\n")
print("Apercu :")
print(df.head(5).to_string(), "\n")
empty = {c: int((df[c].astype(str).str.strip() == "").sum()) for c in df.columns}
print("Cellules vides par colonne (hors colonnes sans vide) :")
print({c: n for c, n in empty.items() if n > 0} or "aucune")
