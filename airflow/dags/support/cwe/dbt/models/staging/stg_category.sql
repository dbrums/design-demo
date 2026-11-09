select
    cast(id as varchar) as id,
    cast(name as varchar) as name, -- noqa: RF04
    cast(status as varchar) as status,
    cast(summary as varchar) as summary -- noqa: RF04
from {{ source('cwe', 'category') }}
