with completed_loads as (
    select
        cast(load_id as varchar) as load_id,
        min(cast(inserted_at as timestamptz) at time zone 'UTC') as first_landed_at
    from {{ source('activities', '_dlt_loads') }}
    where status = 0
    group by 1
),

versions as (
    select
        cast(activity_id as varchar) as activity_id,
        cast(zone as integer) as zone,
        cast(activity_type as varchar) as activity_type,
        cast(activity_subtype as varchar) as activity_subtype,
        cast(testing_window as varchar) as testing_window,
        cast(score as double) as score,
        cast(completed_at as timestamptz) as completed_at,
        cast(loaded_at as timestamptz) as loaded_at,
        cast(updated_at as timestamptz) as updated_at,
        min(completed_loads.first_landed_at) as first_arrived_at,
        bool_or({{ cyber_dbt.selected_load_predicate('activities', 'activities') }}) as is_selected
    from {{ source('activities', 'activities') }} as activities
    inner join completed_loads
        on cast(activities.load_id as varchar) = completed_loads.load_id
    group by all
)

select
    md5(to_json(row(zone, activity_id, updated_at at time zone 'UTC'))) as activity_version_pk,
    *
from versions
