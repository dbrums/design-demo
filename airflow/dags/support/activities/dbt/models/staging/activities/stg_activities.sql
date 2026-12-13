with versions as (
    select
        cast(activity_id as varchar) as activity_id,
        cast(zone as integer) as zone,
        cast(activity_type as varchar) as activity_type,
        cast(activity_subtype as varchar) as activity_subtype,
        cast(testing_window as varchar) as testing_window,
        cast(score as double) as score,
        cast(completed_at as timestamptz) as completed_at,
        cast(loaded_at as timestamptz) as loaded_at,
        cast(updated_at as timestamptz) as updated_at,
        min(
            {% if activities_model_version() == 'anomaly' %}
                coalesce(
                    cast(clock.arrived_at as timestamptz) at time zone 'UTC',
                    cast({{ cyber_dbt.sql_string(var('activities_batch_arrival', '')) }}
                        as timestamptz) at time zone 'UTC'
                )
            {% else %}
                activities.first_landed_at
            {% endif %}
        ) as first_arrived_at,
        bool_or({{ cyber_dbt.selected_load_predicate('activities', 'activities') }}) as is_selected
    from {{ source('activities', 'activities') }} as activities
    {% if activities_model_version() == 'anomaly' %}
    left join read_json(
        {{ cyber_dbt.sql_string(env_var('ACTIVITIES_ARRIVAL_CLOCK', '')) }},
        columns = {'load_id': 'varchar', 'arrived_at': 'varchar'}
    ) as clock on cast(activities.load_id as varchar) = clock.load_id
    {% endif %}
    group by all
)

select
    md5(to_json(row(zone, activity_id, updated_at at time zone 'UTC'))) as activity_version_pk,
    *
from versions
