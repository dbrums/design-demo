select
    weakness.id,
    weakness.name, -- noqa: RF04
    weakness.abstraction,
    weakness.structure,
    weakness.status,
    weakness.description,
    weakness.likelihood_of_exploit
from {{ source('cwe', 'weakness') }} as weakness
where {{ selected_load_predicate('weakness') }}
