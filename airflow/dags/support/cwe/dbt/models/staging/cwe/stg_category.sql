select
    category.id,
    category.name, -- noqa: RF04
    category.status,
    category.summary, -- noqa: RF04
    category.load_date,
    category.load_id,
    cast(category.relationships as json) as relationships,
    cast(category.mapping_notes as json) as mapping_notes,
    cast(category.content_history as json) as content_history,
    cast(category."references" as json) as "references",
    cast(category.notes as json) as notes,
    cast(category.taxonomy_mappings as json) as taxonomy_mappings,
    md5(cast(category.id as varchar)) as category_pk
from {{ source('cwe', 'category') }} as category
where {{ cyber_dbt.selected_load_predicate('cwe', 'category') }}
{{ latest_cwe_entity('category', 'id') }}
