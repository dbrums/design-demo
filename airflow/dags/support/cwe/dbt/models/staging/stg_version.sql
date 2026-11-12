select
    cast(cwe_version.content_version as varchar) as content_version,
    cast(cwe_version.content_date as varchar) as content_date,
    cast(cwe_version.total_weaknesses as bigint) as total_weaknesses,
    cast(cwe_version.total_categories as bigint) as total_categories,
    cast(cwe_version.total_views as bigint) as total_views
from {{ source('cwe', 'version') }} as cwe_version
inner join {{ ref('current_cwe_load') }} as accepted_load
    on cwe_version._dlt_load_id = accepted_load.load_id
