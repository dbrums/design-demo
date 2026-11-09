select
    cast(id as varchar) as id,
    cast(name as varchar) as name, -- noqa: RF04
    cast(type as varchar) as type, -- noqa: RF04
    cast(status as varchar) as status,
    cast(objective as varchar) as objective
from {{ source('cwe', 'view') }}
