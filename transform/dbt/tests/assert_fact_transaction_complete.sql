-- Aucune transaction valide de Silver ne doit se perdre dans les jointures du fait.
-- Le test échoue (renvoie une ligne) si les deux comptages diffèrent.
select silver_rows, fact_rows
from (
    select
        (select count(*) from {{ ref('stg_transactions') }}) as silver_rows,
        (select count(*) from {{ ref('fact_transaction') }}) as fact_rows
) counts
where silver_rows <> fact_rows
