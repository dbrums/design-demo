select
    id,
    name, -- noqa: RF04
    type, -- noqa: RF04
    status,
    objective,
    audience,
    members,
    mapping_notes,
    notes,
    content_history,
    "references",
    view_pk
from {{ ref('stg_view') }}
