select
    run_at,
    table_name,
    rows_bronze,
    rows_after_dedup,
    duplicates_removed,
    rows_silver,
    rows_rejected
from {{ source('silver', 'quality_report') }}
