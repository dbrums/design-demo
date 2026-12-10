select
    cwe_view.id,
    cwe_view.name, -- noqa: RF04
    cwe_view.type, -- noqa: RF04
    cwe_view.status,
    cwe_view.objective,
    cast(cwe_view.audience as json) as audience,
    cast(cwe_view.members as json) as members,
    cast(cwe_view.mapping_notes as json) as mapping_notes,
    cast(cwe_view.notes as json) as notes,
    cast(cwe_view.content_history as json) as content_history,
    cast(cwe_view."references" as json) as "references",
    md5(cast(cwe_view.id as varchar)) as view_pk
from {{ source('cwe', 'view') }} as cwe_view
where {{ cyber_dbt.selected_load_predicate('cwe', 'cwe_view') }}
{{ latest_cwe_entity('cwe_view', 'id') }}
