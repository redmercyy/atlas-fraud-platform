-- Fraude par jour : volume, taux de fraude et montant à risque.
-- « Montant à risque » = total des transactions étiquetées fraude. Quand les règles de
-- fraude existeront, on pourra le remplacer par « total des transactions signalées ».
select
    d.date_key,
    d.date_day,
    count(*) as nb_transactions,
    sum(f.is_fraud) as nb_fraud,
    round(sum(f.is_fraud)::numeric / count(*), 6) as fraud_rate,
    sum(f.amount_mad) as amount_total_mad,
    coalesce(sum(f.amount_mad) filter (where f.is_fraud = 1), 0) as amount_at_risk_mad,
    round(coalesce(sum(f.amount_mad) filter (where f.is_fraud = 1), 0) / sum(f.amount_mad), 6)
        as amount_at_risk_share
from {{ ref('fact_transaction') }} as f
inner join {{ ref('dim_date') }} as d
    on d.date_key = f.date_key
group by d.date_key, d.date_day
