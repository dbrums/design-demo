select
    stock_pk,
    warehouse_id,
    sku,
    quantity_on_hand,
    occurred_at,
    last_event_id
from {{ ref('stg_inventory_events') }}
