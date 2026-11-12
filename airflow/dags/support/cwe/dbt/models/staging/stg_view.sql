select
    cast(cwe_view.id as varchar) as id,
    cast(cwe_view.name as varchar) as name, -- noqa: RF04
    cast(cwe_view.type as varchar) as type, -- noqa: RF04
    cast(cwe_view.status as varchar) as status,
    cast(cwe_view.objective as varchar) as objective
from {{ source('cwe', 'view') }} as cwe_view
inner join {{ ref('current_cwe_load') }} as accepted_load
    on cwe_view._dlt_load_id = accepted_load.load_id
