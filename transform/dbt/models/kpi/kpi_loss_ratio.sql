-- Ratio sinistres / primes (S/P) par produit, plus une ligne « total ».
-- Simplification documentée : sinistres non rejetés déclarés sur la période observée,
-- divisés par les primes annuelles de tous les contrats en portefeuille
-- (pas de prorata de prime acquise, hors périmètre du prototype).
with premiums as (
    select product, count(*) as nb_policies, sum(annual_premium_mad) as premiums_mad
    from {{ ref('stg_policies') }}
    group by product
),

claims as (
    select
        product,
        count(*) as nb_claims,
        sum(claim_amount_mad) as claims_mad,
        min(claim_date) as period_start,
        max(claim_date) as period_end
    from {{ ref('fact_claim') }}
    where status <> 'rejete'
    group by product
),

by_product as (
    select
        p.product,
        p.nb_policies,
        p.premiums_mad,
        coalesce(c.nb_claims, 0) as nb_claims,
        coalesce(c.claims_mad, 0) as claims_mad,
        c.period_start,
        c.period_end
    from premiums as p
    left join claims as c
        on c.product = p.product
),

with_total as (
    select * from by_product
    union all
    select 'total', sum(nb_policies), sum(premiums_mad), sum(nb_claims), sum(claims_mad),
           min(period_start), max(period_end)
    from by_product
)

select
    product,
    nb_policies,
    premiums_mad,
    nb_claims,
    claims_mad,
    round(claims_mad / nullif(premiums_mad, 0), 4) as loss_ratio,
    period_start,
    period_end
from with_total
