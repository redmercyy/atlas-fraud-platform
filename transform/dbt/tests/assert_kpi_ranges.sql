-- Garde-fous sur les KPI : des valeurs hors de ces bornes signalent un problème de données.
-- Repères (CLAUDE.md) : environ 1 500 fraudes pour ~300 000 transactions, soit ~0,5 %.
with overall as (
    select sum(nb_fraud)::numeric / sum(nb_transactions) as fraud_rate
    from {{ ref('kpi_fraud_daily') }}
)

select 'taux de fraude global hors de [0,1 % ; 2 %]' as probleme, fraud_rate::text as valeur
from overall
where fraud_rate not between 0.001 and 0.02

union all

select 'taux de fraude journalier hors de [0 ; 1]', date_key::text
from {{ ref('kpi_fraud_daily') }}
where fraud_rate not between 0 and 1

union all

select 'S/P négatif', product
from {{ ref('kpi_loss_ratio') }}
where loss_ratio < 0

union all

select 'taux de rejet hors de [0 ; 1]', table_name
from {{ ref('kpi_data_quality') }}
where rejection_rate not between 0 and 1

union all

select 'comptages Silver incohérents', table_name
from {{ ref('kpi_data_quality') }}
where rows_after_dedup <> rows_silver + rows_rejected
