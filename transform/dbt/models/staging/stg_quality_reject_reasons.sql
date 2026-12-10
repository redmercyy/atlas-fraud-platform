select
    run_at,
    table_name,
    reject_reason,
    rows_rejected
from {{ source('silver', 'quality_reject_reasons') }}
