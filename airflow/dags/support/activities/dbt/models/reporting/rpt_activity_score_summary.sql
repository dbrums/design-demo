{% if activities_model_version() == 'anomaly' %}
    {{ config(alias='rpt_activity_score_anomaly') }}
{% endif %}

select
    activity_score_summary_pk,
    cast(activity_date as date) as activity_date,
    cast(zone as integer) as zone,
    testing_window,
    cast(activity_count as bigint) as activity_count,
    cast(average_score as double) as average_score
from {{ ref('int_activity_score_summary') }}
