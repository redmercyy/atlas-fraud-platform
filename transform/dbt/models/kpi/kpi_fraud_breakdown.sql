-- Fraude par canal, par pays et par niveau de risque du marchand, sur toute la période.
-- Format « long » : une colonne dimension (canal, pays, risque) et une colonne valeur,
-- pratique pour un seul graphique filtrable dans Superset.
with tx as (
    select f.channel, f.country, m.risk_level, f.amount_mad, f.is_fraud
    from {{ ref('fact_transaction') }} as f
    inner join {{ ref('dim_merchant') }} as m
        on m.merchant_id = f.merchant_id
),

unioned as (
    select 'channel' as dimension, channel as dimension_value, amount_mad, is_fraud from tx
    union all
    select 'country', country, amount_mad, is_fraud from tx
    union all
    select 'merchant_risk', risk_level, amount_mad, is_fraud from tx
)

select
    dimension,
    dimension_value,
    count(*) as nb_transactions,
    sum(is_fraud) as nb_fraud,
    round(sum(is_fraud)::numeric / count(*), 6) as fraud_rate,
    coalesce(sum(amount_mad) filter (where is_fraud = 1), 0) as amount_at_risk_mad
from unioned
group by dimension, dimension_value
