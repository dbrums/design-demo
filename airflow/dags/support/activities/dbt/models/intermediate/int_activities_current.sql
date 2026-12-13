select
    md5(to_json(row(zone, activity_id))) as activity_pk,
    activity_id,
    zone,
    activity_type,
    activity_subtype,
    testing_window,
    score,
    completed_at,
    loaded_at,
    updated_at,
    current_timestamp at time zone 'UTC' as _last_updated_at
from {{ ref('stg_activities') }}
where is_selected
{% if activities_model_version() in ['guid_winter', 'zone_winter'] %}
    and testing_window = 'Winter'
{% endif %}
qualify row_number() over (
    partition by zone, activity_id
    order by updated_at desc
) = 1
