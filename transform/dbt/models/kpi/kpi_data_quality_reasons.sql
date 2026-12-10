-- Détail des rejets du dernier job Silver : combien de lignes par raison.
-- Une ligne peut avoir plusieurs raisons : la somme peut dépasser rows_rejected.
select
    r.run_at,
    r.table_name,
    r.reject_reason,
    r.rows_rejected,
    round(r.rows_rejected::numeric / nullif(q.rows_after_dedup, 0), 6) as share_of_rows
from {{ ref('stg_quality_reject_reasons') }} as r
inner join {{ ref('stg_quality_report') }} as q
    on q.table_name = r.table_name
