select
    cwe_version.content_version,
    cwe_version.content_date,
    cwe_version.total_weaknesses,
    cwe_version.total_categories,
    cwe_version.total_views,
    md5(cast(cwe_version.content_version as varchar)) as version_pk
from {{ source('cwe', 'version') }} as cwe_version
where {{ cyber_dbt.selected_load_predicate('cwe', 'cwe_version') }}
{{ latest_cwe_entity('cwe_version', 'content_version') }}
