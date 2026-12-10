-- Dimension date : un jour par ligne, du premier au dernier jour couvert par les faits.
-- date_key au format AAAAMMJJ (ex. 20260801), la convention habituelle des modèles en étoile.
with bounds as (
    select
        least(min(t.min_d), min(c.min_d)) as first_day,
        greatest(max(t.max_d), max(c.max_d)) as last_day
    from (select min(event_date) as min_d, max(event_date) as max_d
          from {{ ref('stg_transactions') }}) t
    cross join (select min(claim_date) as min_d, max(claim_date) as max_d
                from {{ ref('stg_claims') }}) c
),

days as (
    select generate_series(first_day, last_day, interval '1 day')::date as date_day
    from bounds
)

select
    to_char(date_day, 'YYYYMMDD')::integer as date_key,
    date_day,
    extract(year from date_day)::integer as year,
    extract(quarter from date_day)::integer as quarter,
    extract(month from date_day)::integer as month,
    (array['janvier', 'février', 'mars', 'avril', 'mai', 'juin', 'juillet', 'août',
           'septembre', 'octobre', 'novembre', 'décembre'])[extract(month from date_day)::integer]
        as month_name,
    extract(isodow from date_day)::integer as day_of_week,   -- 1 = lundi ... 7 = dimanche
    (array['lundi', 'mardi', 'mercredi', 'jeudi', 'vendredi', 'samedi', 'dimanche'])
        [extract(isodow from date_day)::integer] as day_name,
    extract(isodow from date_day) in (6, 7) as is_weekend
from days
