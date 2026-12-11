select
    stock_pk,
    warehouse_id,
    sku,
    quantity_on_hand,
    occurred_at,
    last_event_id,
    current_timestamp at time zone 'UTC' as _last_updated_at
from {{ ref('stg_inventory_events') }}
