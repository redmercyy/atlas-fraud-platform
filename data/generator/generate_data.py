"""
Générateur de données synthétiques pour Atlas Banque & Assurance (cas fictif).

Produit cinq fichiers CSV dans le dossier de sortie :
  customers.csv, accounts.csv, merchants.csv, transactions.csv,
  policies.csv, claims.csv

Toutes les données sont FICTIVES : noms, CIN, téléphones, IBAN, montants.
Par défaut, du bruit réaliste est injecté (doublons, valeurs manquantes,
formats de date mélangés...) pour tester les contrôles qualité du pipeline.

Exemple :
    python data/generator/generate_data.py
    python data/generator/generate_data.py --transactions 50000 --no-noise
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

# --------------------------------------------------------------------------
# Référentiels (sans accents pour éviter les soucis d'encodage)
# --------------------------------------------------------------------------
FIRST_NAMES = [
    "Mohamed", "Ahmed", "Youssef", "Omar", "Hamza", "Anas", "Mehdi", "Karim",
    "Rachid", "Said", "Hassan", "Khalid", "Amine", "Ayoub", "Ismail", "Adil",
    "Fatima", "Khadija", "Aicha", "Salma", "Sara", "Imane", "Zineb", "Meryem",
    "Nadia", "Hajar", "Amina", "Houda", "Loubna", "Soukaina", "Kenza", "Rania",
]
LAST_NAMES = [
    "Alaoui", "Bennani", "El Idrissi", "Tazi", "Berrada", "Fassi", "Chraibi",
    "Lahlou", "Benjelloun", "Skalli", "Amrani", "Naciri", "Ouazzani", "Saidi",
    "Mansouri", "Bouazza", "El Amrani", "Hajji", "Benkirane", "Zahidi",
    "Rifi", "Haddad", "Cherkaoui", "Slaoui", "Kettani", "Lamrani", "Sbai",
    "Daoudi", "Belkhayat", "Guerraoui",
]
# (ville, poids, lettre(s) de CIN)
CITIES = [
    ("Casablanca", 0.22), ("Rabat", 0.10), ("Fes", 0.09), ("Marrakech", 0.09),
    ("Tanger", 0.08), ("Agadir", 0.07), ("Meknes", 0.06), ("Oujda", 0.05),
    ("Kenitra", 0.05), ("Tetouan", 0.04), ("Sale", 0.05), ("Safi", 0.03),
    ("Laayoune", 0.02), ("El Jadida", 0.03), ("Nador", 0.02),
]
CIN_PREFIXES = ["A", "B", "BE", "BH", "BJ", "BK", "C", "D", "EE", "F", "G",
                "H", "J", "K", "L", "M", "T", "U", "W", "Z"]
MERCHANT_CATEGORIES = [
    ("Supermarche", "low", 0.25), ("Pharmacie", "low", 0.12),
    ("Station-service", "low", 0.12), ("Restaurant", "low", 0.15),
    ("Vetements", "low", 0.10), ("Electronique", "medium", 0.08),
    ("Voyage et hotellerie", "medium", 0.08), ("Bijouterie", "high", 0.04),
    ("Jeux en ligne", "high", 0.03), ("Transfert d'argent", "high", 0.03),
]
FOREIGN_COUNTRIES = ["FR", "ES", "US", "AE", "TR", "GB", "DE", "IT", "NG", "RU"]


# --------------------------------------------------------------------------
# Utilitaires
# --------------------------------------------------------------------------
def weighted_choice(rng, items, weights, size):
    w = np.array(weights, dtype=float)
    return rng.choice(items, size=size, p=w / w.sum())


def make_ids(prefix, n, width):
    return [f"{prefix}{i:0{width}d}" for i in range(1, n + 1)]


def random_digits(rng, n_rows, length):
    """Chaînes de chiffres aléatoires (avec zéros initiaux possibles)."""
    digits = rng.integers(0, 10, size=(n_rows, length))
    return ["".join(map(str, row)) for row in digits]


# --------------------------------------------------------------------------
# Génération des tables
# --------------------------------------------------------------------------
def make_customers(rng, n, start_date):
    first = rng.choice(FIRST_NAMES, size=n)
    last = rng.choice(LAST_NAMES, size=n)
    city = weighted_choice(rng, [c[0] for c in CITIES], [c[1] for c in CITIES], n)
    age_days = rng.integers(18 * 365, 80 * 365, size=n)
    birth = pd.Timestamp(start_date) - pd.to_timedelta(age_days, unit="D")
    created_days = rng.integers(30, 3650, size=n)
    created = pd.Timestamp(start_date) - pd.to_timedelta(created_days, unit="D")
    cin = [
        f"{rng.choice(CIN_PREFIXES)}{d}"
        for d in random_digits(rng, n, 6)
    ]
    phone = [
        f"+212{rng.choice(['6', '7'])}{d}" for d in random_digits(rng, n, 8)
    ]
    suffix = rng.integers(1, 999, size=n)
    email = [
        f"{f.lower()}.{l.lower().replace(' ', '')}{s}@example.com"
        for f, l, s in zip(first, last, suffix)
    ]
    segment = weighted_choice(rng, ["retail", "premium", "pro"], [0.75, 0.20, 0.05], n)
    return pd.DataFrame({
        "customer_id": make_ids("C", n, 6),
        "first_name": first,
        "last_name": last,
        "birth_date": birth.strftime("%Y-%m-%d"),
        "cin": cin,
        "phone": phone,
        "email": email,
        "city": city,
        "segment": segment,
        "created_at": created.strftime("%Y-%m-%d"),
    })


def make_accounts(rng, customers, start_date):
    n_accounts = np.where(rng.random(len(customers)) < 0.8, 1, 2)
    owner = np.repeat(customers["customer_id"].to_numpy(), n_accounts)
    n = len(owner)
    check = random_digits(rng, n, 2)
    body = random_digits(rng, n, 24)
    opened = pd.Timestamp(start_date) - pd.to_timedelta(
        rng.integers(10, 3000, size=n), unit="D")
    return pd.DataFrame({
        "account_id": make_ids("A", n, 7),
        "customer_id": owner,
        # IBAN fictif : ne correspond à aucun compte réel
        "iban": [f"MA{c}{b}" for c, b in zip(check, body)],
        "account_type": weighted_choice(rng, ["courant", "epargne"], [0.8, 0.2], n),
        "opened_at": opened.strftime("%Y-%m-%d"),
    })


def make_merchants(rng, n):
    cats = [c[0] for c in MERCHANT_CATEGORIES]
    risks = {c[0]: c[1] for c in MERCHANT_CATEGORIES}
    category = weighted_choice(rng, cats, [c[2] for c in MERCHANT_CATEGORIES], n)
    city = weighted_choice(rng, [c[0] for c in CITIES], [c[1] for c in CITIES], n)
    ids = make_ids("M", n, 5)
    return pd.DataFrame({
        "merchant_id": ids,
        "merchant_name": [f"{c} {v} {i[-3:]}" for c, v, i in zip(category, city, ids)],
        "category": category,
        "city": city,
        "risk_level": [risks[c] for c in category],
    })


def hour_weights_normal():
    w = np.array([1, 1, 1, 1, 1, 2, 4, 7, 9, 10, 10, 10,
                  10, 10, 10, 9, 9, 9, 9, 8, 6, 4, 2, 1], dtype=float)
    return w / w.sum()


def hour_weights_fraud():
    w = np.array([8, 9, 10, 10, 9, 8, 4, 3, 3, 3, 3, 3,
                  3, 3, 3, 3, 3, 3, 3, 3, 4, 5, 6, 7], dtype=float)
    return w / w.sum()


def make_transactions(rng, accounts, merchants, n, fraud_rate, start_date, days):
    start = pd.Timestamp(start_date)
    n_fraud = int(round(n * fraud_rate))
    n_normal = n - n_fraud
    account_ids = accounts["account_id"].to_numpy()

    # ---- Transactions normales -------------------------------------------
    day = rng.integers(0, days, size=n_normal)
    hour = rng.choice(24, size=n_normal, p=hour_weights_normal())
    sec = rng.integers(0, 3600, size=n_normal)
    ts_normal = start + pd.to_timedelta(day * 86400 + hour * 3600 + sec, unit="s")

    risk_w = merchants["risk_level"].map({"low": 0.70, "medium": 0.25, "high": 0.05})
    merchant_normal = rng.choice(
        merchants["merchant_id"].to_numpy(), size=n_normal,
        p=(risk_w / risk_w.sum()).to_numpy())

    channel = weighted_choice(rng, ["POS", "ONLINE", "ATM"], [0.60, 0.25, 0.15], n_normal)
    amount = np.round(np.clip(rng.lognormal(np.log(250), 0.9, size=n_normal), 2, 30000), 2)
    atm = channel == "ATM"
    amount[atm] = rng.choice([100, 200, 300, 500, 1000, 2000], size=atm.sum())
    country = np.where(rng.random(n_normal) < 0.97, "MA",
                       rng.choice(FOREIGN_COUNTRIES, size=n_normal))

    normal = pd.DataFrame({
        "account_id": rng.choice(account_ids, size=n_normal),
        "merchant_id": merchant_normal,
        "timestamp": ts_normal,
        "amount_mad": amount,
        "channel": channel,
        "country": country,
        "is_fraud": 0,
    })

    # ---- Transactions frauduleuses (par rafales) ---------------------------
    risky = merchants.loc[merchants["risk_level"].isin(["high", "medium"]), "merchant_id"].to_numpy()
    rows = []
    produced = 0
    while produced < n_fraud:
        size = int(min(rng.integers(1, 6), n_fraud - produced))
        acc = rng.choice(account_ids)
        d = rng.integers(0, days)
        h = rng.choice(24, p=hour_weights_fraud())
        t0 = start + pd.Timedelta(days=int(d), hours=int(h), seconds=int(rng.integers(0, 3600)))
        offsets = np.sort(rng.integers(0, 900, size=size))  # rafale sur 15 min max
        foreign = rng.choice(FOREIGN_COUNTRIES)
        for off in offsets:
            rows.append({
                "account_id": acc,
                "merchant_id": rng.choice(risky),
                "timestamp": t0 + pd.Timedelta(seconds=int(off)),
                "amount_mad": round(float(np.clip(rng.lognormal(np.log(1800), 0.8), 200, 50000)), 2),
                "channel": "ONLINE" if rng.random() < 0.8 else "POS",
                "country": foreign,
                "is_fraud": 1,
            })
        produced += size
    fraud = pd.DataFrame(rows)

    tx = pd.concat([normal, fraud], ignore_index=True)
    tx = tx.sort_values("timestamp").reset_index(drop=True)
    tx.insert(0, "transaction_id", make_ids("T", len(tx), 10))
    return tx


def make_policies_and_claims(rng, customers, start_date, days):
    start = pd.Timestamp(start_date)
    has_policy = rng.random(len(customers)) < 0.40
    owners = customers.loc[has_policy, "customer_id"].to_numpy()
    n = len(owners)
    product = weighted_choice(rng, ["auto", "habitation"], [0.65, 0.35], n)
    premium = np.where(
        product == "auto",
        rng.lognormal(np.log(3500), 0.4, size=n),
        rng.lognormal(np.log(1200), 0.4, size=n),
    )
    policy_start = start - pd.to_timedelta(rng.integers(30, 730, size=n), unit="D")
    policies = pd.DataFrame({
        "policy_id": make_ids("P", n, 6),
        "customer_id": owners,
        "product": product,
        "annual_premium_mad": np.round(premium, 2),
        "start_date": policy_start.strftime("%Y-%m-%d"),
    })

    # ~4 % des contrats déclarent un sinistre sur la période
    has_claim = rng.random(n) < 0.04
    claimed = policies.loc[has_claim].reset_index(drop=True)
    m = len(claimed)
    claim_amount = np.where(
        claimed["product"] == "auto",
        rng.lognormal(np.log(6000), 1.0, size=m),
        rng.lognormal(np.log(9000), 1.0, size=m),
    )
    claim_date = start + pd.to_timedelta(rng.integers(0, days, size=m), unit="D")
    claims = pd.DataFrame({
        "claim_id": make_ids("S", m, 6),
        "policy_id": claimed["policy_id"],
        "claim_date": claim_date.strftime("%Y-%m-%d"),
        "claim_amount_mad": np.round(np.clip(claim_amount, 300, 300000), 2),
        "status": weighted_choice(rng, ["ouvert", "clos", "rejete"], [0.30, 0.55, 0.15], m),
    })
    return policies, claims


# --------------------------------------------------------------------------
# Bruit réaliste
# --------------------------------------------------------------------------
def add_noise_transactions(rng, tx):
    tx = tx.copy()
    n = len(tx)
    tx["timestamp"] = tx["timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S").astype(object)

    # formats de date mélangés (2 %)
    idx = rng.choice(n, size=int(n * 0.02), replace=False)
    parsed = pd.to_datetime(tx.loc[idx, "timestamp"])
    tx.loc[idx, "timestamp"] = parsed.dt.strftime("%d/%m/%Y %H:%M")

    # valeurs manquantes
    tx.loc[rng.choice(n, size=int(n * 0.005), replace=False), "merchant_id"] = np.nan
    tx.loc[rng.choice(n, size=int(n * 0.002), replace=False), "amount_mad"] = np.nan
    # montants négatifs aberrants
    neg = rng.choice(n, size=int(n * 0.001), replace=False)
    tx.loc[neg, "amount_mad"] = -tx.loc[neg, "amount_mad"].abs()

    # doublons exacts (1 %)
    dup = tx.iloc[rng.choice(n, size=int(n * 0.01), replace=False)]
    tx = pd.concat([tx, dup], ignore_index=True)
    return tx


def add_noise_customers(rng, customers):
    c = customers.copy()
    n = len(c)
    # villes : casse et espaces incohérents
    i = rng.choice(n, size=int(n * 0.03), replace=False)
    c.loc[i, "city"] = c.loc[i, "city"].str.upper() + " "
    # e-mails manquants
    c.loc[rng.choice(n, size=int(n * 0.02), replace=False), "email"] = np.nan
    # téléphones au format local
    j = rng.choice(n, size=int(n * 0.05), replace=False)
    c.loc[j, "phone"] = c.loc[j, "phone"].str.replace("+212", "0", regex=False)
    # dates de naissance au format jj/mm/aaaa
    k = rng.choice(n, size=int(n * 0.02), replace=False)
    c.loc[k, "birth_date"] = pd.to_datetime(c.loc[k, "birth_date"]).dt.strftime("%d/%m/%Y")
    return c


# --------------------------------------------------------------------------
# Programme principal
# --------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser(description="Génère des données synthétiques (banque/assurance).")
    p.add_argument("--customers", type=int, default=10000)
    p.add_argument("--transactions", type=int, default=300000)
    p.add_argument("--merchants", type=int, default=400)
    p.add_argument("--fraud-rate", type=float, default=0.005, help="part de transactions frauduleuses")
    p.add_argument("--start-date", default="2026-08-01")
    p.add_argument("--days", type=int, default=90)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--no-noise", action="store_true", help="désactive le bruit (données propres)")
    p.add_argument("--out", default="data/generated")
    args = p.parse_args()

    rng = np.random.default_rng(args.seed)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    customers = make_customers(rng, args.customers, args.start_date)
    accounts = make_accounts(rng, customers, args.start_date)
    merchants = make_merchants(rng, args.merchants)
    tx = make_transactions(rng, accounts, merchants, args.transactions,
                           args.fraud_rate, args.start_date, args.days)
    policies, claims = make_policies_and_claims(rng, customers, args.start_date, args.days)

    n_fraud = int(tx["is_fraud"].sum())
    if not args.no_noise:
        tx = add_noise_transactions(rng, tx)
        customers = add_noise_customers(rng, customers)

    tables = {
        "customers": customers, "accounts": accounts, "merchants": merchants,
        "transactions": tx, "policies": policies, "claims": claims,
    }
    for name, df in tables.items():
        df.to_csv(out / f"{name}.csv", index=False, encoding="utf-8")

    print(f"Données écrites dans : {out.resolve()}")
    for name, df in tables.items():
        print(f"  {name:<13} {len(df):>9,} lignes")
    print(f"Fraudes injectées : {n_fraud} ({n_fraud / args.transactions:.2%} des transactions)")
    print("Bruit injecté     :", "non" if args.no_noise else "oui")
    print("Rappel : toutes les données sont fictives.")


if __name__ == "__main__":
    main()
