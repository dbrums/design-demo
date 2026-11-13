select
    cwe_view.id,
    cwe_view.name, -- noqa: RF04
    cwe_view.type, -- noqa: RF04
    cwe_view.status,
    cwe_view.objective
from {{ source('cwe', 'view') }} as cwe_view
where {{ selected_load_predicate('cwe_view') }}
