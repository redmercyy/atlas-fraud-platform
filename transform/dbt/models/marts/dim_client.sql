-- Dimension client : une ligne par client. Aucune donnée personnelle, même hachée.
select
    client_id,
    birth_year,
    case
        when birth_year is null then 'inconnu'
        when {{ var('reference_year') }} - birth_year < 25 then '18-24'
        when {{ var('reference_year') }} - birth_year < 35 then '25-34'
        when {{ var('reference_year') }} - birth_year < 50 then '35-49'
        when {{ var('reference_year') }} - birth_year < 65 then '50-64'
        else '65+'
    end as age_band,
    city,
    segment,
    created_at
from {{ ref('stg_customers') }}
