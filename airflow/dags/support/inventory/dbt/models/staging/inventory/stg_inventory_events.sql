with selected_events as (
    select distinct
        cast(events.event_id as varchar) as last_event_id,
        cast(events.warehouse_id as varchar) as warehouse_id,
        cast(events.sku as varchar) as sku,
        cast(events.quantity_on_hand as bigint) as quantity_on_hand,
        cast(events.occurred_at as timestamptz) as occurred_at
    from {{ source('inventory', 'events') }} as events
    where {{ cyber_dbt.selected_load_predicate('inventory', 'events') }}
)

select
    warehouse_id,
    sku,
    quantity_on_hand,
    occurred_at,
    last_event_id,
    md5(to_json(list_value(warehouse_id, sku))) as stock_pk
from selected_events
qualify row_number() over (
    partition by warehouse_id, sku
    order by occurred_at desc, last_event_id desc
) = 1
-- Keep conflicting copies visible to the event-ID uniqueness test.
or count(*) over (partition by last_event_id) > 1
