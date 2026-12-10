-- Marchands (des entreprises, pas des personnes : leur nom n'est pas une donnée personnelle).
select
    merchant_id,
    merchant_name,
    category,
    city,
    risk_level
from {{ source('silver', 'merchants') }}
