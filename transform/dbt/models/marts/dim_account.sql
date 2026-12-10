-- Dimension compte : une ligne par compte. Elle fait le lien transaction -> client,
-- car une transaction ne connaît que son compte.
select
    account_id,
    client_id,
    account_type,
    opened_at
from {{ ref('stg_accounts') }}
