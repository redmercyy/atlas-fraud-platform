"""Tests du générateur de données synthétiques.

Lancer depuis la racine du projet :
    pytest tests/ -v
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "data" / "generator"))
import generate_data as g  # noqa: E402

START = "2026-08-01"
DAYS = 30


@pytest.fixture(scope="module")
def world():
    """Petit jeu de données propre, partagé par les tests."""
    rng = np.random.default_rng(123)
    customers = g.make_customers(rng, 300, START)
    accounts = g.make_accounts(rng, customers, START)
    merchants = g.make_merchants(rng, 50)
    tx = g.make_transactions(rng, accounts, merchants, 5000, 0.02, START, DAYS)
    policies, claims = g.make_policies_and_claims(rng, customers, START, DAYS)
    return dict(customers=customers, accounts=accounts, merchants=merchants,
                tx=tx, policies=policies, claims=claims)


def test_reproducible_with_same_seed():
    a = g.make_customers(np.random.default_rng(7), 50, START)
    b = g.make_customers(np.random.default_rng(7), 50, START)
    pd.testing.assert_frame_equal(a, b)


def test_different_seed_gives_different_data():
    a = g.make_customers(np.random.default_rng(1), 50, START)
    b = g.make_customers(np.random.default_rng(2), 50, START)
    assert not a.equals(b)


def test_primary_keys_are_unique(world):
    assert world["customers"]["customer_id"].is_unique
    assert world["accounts"]["account_id"].is_unique
    assert world["merchants"]["merchant_id"].is_unique
    assert world["tx"]["transaction_id"].is_unique
    assert world["policies"]["policy_id"].is_unique


def test_foreign_keys_are_consistent(world):
    assert set(world["accounts"]["customer_id"]) <= set(world["customers"]["customer_id"])
    assert set(world["tx"]["account_id"]) <= set(world["accounts"]["account_id"])
    assert set(world["tx"]["merchant_id"]) <= set(world["merchants"]["merchant_id"])
    assert set(world["policies"]["customer_id"]) <= set(world["customers"]["customer_id"])
    assert set(world["claims"]["policy_id"]) <= set(world["policies"]["policy_id"])


def test_exact_number_of_transactions_and_frauds(world):
    tx = world["tx"]
    assert len(tx) == 5000
    assert tx["is_fraud"].sum() == round(5000 * 0.02)


def test_transactions_are_sorted_by_time(world):
    assert world["tx"]["timestamp"].is_monotonic_increasing


def test_timestamps_stay_inside_the_period(world):
    ts = world["tx"]["timestamp"]
    start = pd.Timestamp(START)
    assert ts.min() >= start
    assert ts.max() < start + pd.Timedelta(days=DAYS + 1)


def test_amounts_are_positive_and_bounded_when_clean(world):
    amount = world["tx"]["amount_mad"]
    assert amount.notna().all()
    assert (amount > 0).all()
    assert amount.max() <= 50000


def test_frauds_look_different_from_normal(world):
    tx = world["tx"]
    fraud, normal = tx[tx["is_fraud"] == 1], tx[tx["is_fraud"] == 0]
    assert fraud["amount_mad"].median() > 3 * normal["amount_mad"].median()
    assert (fraud["country"] != "MA").all()
    assert (normal["country"] != "MA").mean() < 0.10


def test_frauds_come_in_bursts(world):
    """Au moins un compte a 2 fraudes ou plus en moins de 15 minutes."""
    fraud = world["tx"].query("is_fraud == 1").sort_values(["account_id", "timestamp"])
    gaps = fraud.groupby("account_id")["timestamp"].diff().dropna()
    assert (gaps <= pd.Timedelta(minutes=15)).any()


def test_hour_profiles_are_probability_distributions():
    for w in (g.hour_weights_normal(), g.hour_weights_fraud()):
        assert len(w) == 24
        assert w.sum() == pytest.approx(1.0)


def test_weighted_choice_respects_weights():
    rng = np.random.default_rng(0)
    draws = g.weighted_choice(rng, ["a", "b"], [0.9, 0.1], 10000)
    assert (draws == "a").mean() == pytest.approx(0.9, abs=0.02)


def test_make_ids_format():
    assert g.make_ids("C", 3, 6) == ["C000001", "C000002", "C000003"]


def test_noise_creates_the_expected_defects(world):
    rng = np.random.default_rng(5)
    clean = world["tx"]
    noisy = g.add_noise_transactions(rng, clean)
    n = len(clean)

    assert len(noisy) == n + int(n * 0.01)                       # doublons ajoutés
    assert noisy.duplicated().sum() >= int(n * 0.01) - 1        # copies exactes
    assert noisy["merchant_id"].isna().sum() > 0                 # valeurs manquantes
    assert noisy["amount_mad"].isna().sum() > 0
    assert (noisy["amount_mad"] < 0).sum() > 0                   # montants négatifs
    assert noisy["timestamp"].astype(str).str.contains("/").sum() > 0  # formats mélangés


def test_noise_does_not_modify_the_input(world):
    before = world["tx"].copy()
    g.add_noise_transactions(np.random.default_rng(5), world["tx"])
    pd.testing.assert_frame_equal(before, world["tx"])


def test_customers_noise(world):
    noisy = g.add_noise_customers(np.random.default_rng(9), world["customers"])
    assert noisy["email"].isna().sum() > 0
    assert noisy["phone"].str.startswith("0").sum() > 0
    assert (noisy["city"].str.endswith(" ")).sum() > 0
