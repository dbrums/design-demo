select
    activity_id as activity_pk,
    activity_id,
    zone,
    activity_type,
    activity_subtype,
    testing_window,
    score,
    cast(completed_at at time zone 'UTC' as date) as activity_date,
    completed_at,
    loaded_at,
    updated_at,
    _last_updated_at
from {{ ref('int_activities_current') }}
