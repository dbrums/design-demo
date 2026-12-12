with completed_loads as (
    select
        cast(load_id as varchar) as load_id,
        min(cast(inserted_at as timestamptz) at time zone 'UTC') as completed_at
    from {{ source('inventory', '_dlt_loads') }}
    where status = 0
    group by cast(load_id as varchar)
)

select
    events.event_id as event_pk,
    min(completed_loads.completed_at) as first_arrived_at
from {{ source('inventory', 'events') }} as events
inner join completed_loads on cast(events.load_id as varchar) = completed_loads.load_id
group by events.event_id
