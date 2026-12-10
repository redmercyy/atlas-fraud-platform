-- Dimension marchand : une ligne par marchand.
select
    merchant_id,
    merchant_name,
    category,
    city,
    risk_level,
    risk_level = 'high' as is_risky
from {{ ref('stg_merchants') }}
