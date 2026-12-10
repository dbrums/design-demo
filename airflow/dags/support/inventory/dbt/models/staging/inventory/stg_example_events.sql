select cast(events.event_id as varchar) as event_pk
from {{ source('inventory', 'events') }} as events
where {{ cyber_dbt.selected_load_predicate('inventory', 'events') }}
