select
    policy_id,
    customer_id as client_id,
    product,
    annual_premium_mad,
    start_date
from {{ source('silver', 'policies') }}
