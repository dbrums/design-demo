select
    id,
    name, -- noqa: RF04
    abstraction,
    structure,
    status,
    description,
    likelihood_of_exploit
from {{ ref('stg_weakness') }}
