select
    claim_id,
    policy_id,
    claim_date,
    claim_amount_mad,
    status
from {{ source('silver', 'claims') }}
