select
    cast(content_version as varchar) as content_version,
    cast(content_date as varchar) as content_date,
    cast(total_weaknesses as bigint) as total_weaknesses,
    cast(total_categories as bigint) as total_categories,
    cast(total_views as bigint) as total_views
from {{ source('cwe', 'version') }}
