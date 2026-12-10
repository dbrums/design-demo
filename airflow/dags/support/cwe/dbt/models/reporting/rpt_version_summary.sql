select
    content_version,
    content_date,
    total_weaknesses,
    total_categories,
    total_views,
    version_pk
from {{ ref('stg_version') }}
