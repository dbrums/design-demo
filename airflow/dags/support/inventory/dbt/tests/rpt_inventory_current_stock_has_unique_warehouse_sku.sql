select
    warehouse_id,
    sku
from {{ ref('rpt_inventory_current_stock') }}
group by warehouse_id, sku
having count(*) > 1
