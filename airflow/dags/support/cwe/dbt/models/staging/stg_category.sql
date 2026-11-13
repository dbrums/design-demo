select
    category.id,
    category.name, -- noqa: RF04
    category.status,
    category.summary, -- noqa: RF04
    category.load_date,
    category.load_id
from {{ source('cwe', 'category') }} as category
where {{ selected_load_predicate('category') }}
