-- Fait transaction : une ligne par transaction par carte valide.
-- Les jointures internes ne perdent aucune ligne (Silver a déjà rejeté les transactions
-- sans compte ni marchand) ; le test assert_fact_transaction_complete le vérifie.
select
    t.transaction_id,
    to_char(t.event_date, 'YYYYMMDD')::integer as date_key,
    t.account_id,
    a.client_id,
    t.merchant_id,
    t.event_time,
    extract(hour from t.event_time)::integer as event_hour,
    t.amount_mad,
    t.channel,
    t.country,
    t.country <> '{{ var("home_country") }}' as is_foreign,
    -- nuit : de minuit à 5 h 59 (même définition que la future règle de fraude « nuit »)
    extract(hour from t.event_time) < 6 as is_night,
    t.is_fraud
from {{ ref('stg_transactions') }} as t
inner join {{ ref('dim_account') }} as a
    on a.account_id = t.account_id
