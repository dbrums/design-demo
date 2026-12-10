select
    id,
    name, -- noqa: RF04
    status,
    summary, -- noqa: RF04
    load_date,
    load_id,
    relationships,
    mapping_notes,
    content_history,
    "references",
    notes,
    taxonomy_mappings,
    category_pk
from {{ ref('stg_category') }}
