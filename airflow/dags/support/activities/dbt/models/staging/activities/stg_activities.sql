with selected_versions as (
    select distinct
        cast(activity_id as varchar) as activity_id,
        cast(zone as integer) as zone,
        cast(activity_type as varchar) as activity_type,
        cast(activity_subtype as varchar) as activity_subtype,
        cast(testing_window as varchar) as testing_window,
        cast(score as double) as score,
        cast(completed_at as timestamptz) as completed_at,
        cast(loaded_at as timestamptz) as loaded_at,
        cast(updated_at as timestamptz) as updated_at
    from {{ source('activities', 'activities') }} as activities
    where {{ cyber_dbt.selected_load_predicate('activities', 'activities') }}
)

select
    md5(to_json(row(zone, activity_id, updated_at at time zone 'UTC'))) as activity_version_pk,
    *
from selected_versions
