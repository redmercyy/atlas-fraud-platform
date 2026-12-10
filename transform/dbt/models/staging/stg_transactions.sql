-- Transactions. event_time est l'heure locale telle que générée (Spark l'a stockée en UTC
-- sans la décaler), on peut donc en tirer directement l'heure de la journée.
select
    transaction_id,
    account_id,
    merchant_id,
    event_time,
    event_date,
    amount_mad,
    channel,
    country,
    is_fraud
from {{ source('silver', 'transactions') }}
