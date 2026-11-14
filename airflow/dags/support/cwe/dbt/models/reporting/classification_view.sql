select
    id,
    name, -- noqa: RF04
    type, -- noqa: RF04
    status,
    objective
from {{ ref('stg_view') }}
