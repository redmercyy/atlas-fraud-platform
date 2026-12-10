-- Qualité des données du dernier job Silver : taux de rejet par table.
-- Source : silver/_reports/latest.json, chargé par gold_loader.py.
select
    run_at,
    table_name,
    rows_bronze,
    rows_after_dedup,
    duplicates_removed,
    rows_silver,
    rows_rejected,
    round(rows_rejected::numeric / nullif(rows_after_dedup, 0), 6) as rejection_rate
from {{ ref('stg_quality_report') }}
