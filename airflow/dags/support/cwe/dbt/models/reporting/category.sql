select
    id,
    name, -- noqa: RF04
    status,
    summary, -- noqa: RF04
    load_date,
    load_id
from {{ ref('stg_category') }}
