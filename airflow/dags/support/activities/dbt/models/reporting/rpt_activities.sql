{% set version = activities_model_version() %}
{% set use_zone_key = version != 'guid_winter' %}
{% if version == 'anomaly' %}
    {{ config(alias='rpt_activities_anomaly') }}
{% elif use_zone_key %}
    {{ config(alias='rpt_activities_by_zone') }}
{% endif %}

select
    {{ 'activity_pk' if use_zone_key else 'activity_id' }} as activity_pk,
    activity_id,
    zone,
    activity_type,
    activity_subtype,
    testing_window,
    score,
    cast(completed_at at time zone 'UTC' as date) as activity_date,
    completed_at,
    loaded_at,
    updated_at,
    _last_updated_at
from {{ ref('int_activities_current') }}
