select
    cast(category.id as varchar) as id,
    cast(category.name as varchar) as name, -- noqa: RF04
    cast(category.status as varchar) as status,
    cast(category.summary as varchar) as summary -- noqa: RF04
from {{ source('cwe', 'category') }} as category
inner join {{ ref('current_cwe_load') }} as accepted_load
    on category._dlt_load_id = accepted_load.load_id
