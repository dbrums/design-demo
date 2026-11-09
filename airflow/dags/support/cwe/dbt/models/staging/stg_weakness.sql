select
    cast(id as varchar) as id,
    cast(name as varchar) as name, -- noqa: RF04
    cast(abstraction as varchar) as abstraction,
    cast(structure as varchar) as structure,
    cast(status as varchar) as status,
    cast(description as varchar) as description,
    cast(likelihood_of_exploit as varchar) as likelihood_of_exploit
from {{ source('cwe', 'weakness') }}
