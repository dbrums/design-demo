select
    row_id,
    load_date,
    load_id
from {{ source('cwe', 'events') }} as landed
where {{ selected_load_predicate('cwe', 'landed') }}
