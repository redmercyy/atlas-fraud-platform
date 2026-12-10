-- Comptes : l'empreinte de l'IBAN reste dans Silver.
select
    account_id,
    customer_id as client_id,
    account_type,
    opened_at
from {{ source('silver', 'accounts') }}
