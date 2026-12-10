-- Clients : on ne garde que les colonnes utiles à l'analyse.
-- Les empreintes (CIN, téléphone, e-mail) restent dans Silver : Gold n'en a pas besoin.
select
    customer_id as client_id,
    birth_year,
    city,
    segment,
    created_at
from {{ source('silver', 'customers') }}
