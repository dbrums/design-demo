select
    activity_arrival_pk,
    zone,
    arrival_day_at,
    lag_p95_hours,
    correction_pct
from {{ ref('int_activity_arrival_metrics') }}
