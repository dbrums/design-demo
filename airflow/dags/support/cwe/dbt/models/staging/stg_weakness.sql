select
    cast(weakness.id as varchar) as id,
    cast(weakness.name as varchar) as name, -- noqa: RF04
    cast(weakness.abstraction as varchar) as abstraction,
    cast(weakness.structure as varchar) as structure,
    cast(weakness.status as varchar) as status,
    cast(weakness.description as varchar) as description,
    cast(weakness.likelihood_of_exploit as varchar) as likelihood_of_exploit
from {{ source('cwe', 'weakness') }} as weakness
inner join {{ ref('current_cwe_load') }} as accepted_load
    on weakness._dlt_load_id = accepted_load.load_id
