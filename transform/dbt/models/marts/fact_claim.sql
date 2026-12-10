-- Fait sinistre : une ligne par sinistre, avec le produit et le client du contrat.
-- Les contrats n'ont pas leur propre dimension : leurs attributs utiles sont portés ici.
select
    c.claim_id,
    to_char(c.claim_date, 'YYYYMMDD')::integer as date_key,
    c.policy_id,
    p.client_id,
    p.product,
    p.start_date as policy_start_date,
    c.claim_date,
    c.claim_amount_mad,
    c.status
from {{ ref('stg_claims') }} as c
inner join {{ ref('stg_policies') }} as p
    on p.policy_id = c.policy_id
