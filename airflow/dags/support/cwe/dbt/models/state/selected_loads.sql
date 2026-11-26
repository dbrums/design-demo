{% set selection = selected_load() %}
{{ config(
    materialized='table',
    schema='pipeline_state',
    tags=['cwe_reporting']
) }}

{% if selection['mode'] in ['exact', 'date_range', 'after'] %}
with load_partitions as (
    select distinct
        regexp_extract(file, '/load_id=([^/]+)/', 1) as load_id,
        cast(regexp_extract(file, '/load_date=([^/]+)/', 1) as date) as load_date
    from glob({{ sql_string(
        env_var('DLT_LANDING_PATH') ~ '/*/load_date=*/load_id=*/*.jsonl*'
    ) }})
)
{% endif %}

select distinct cast(completed.load_id as varchar) as load_id
from {{ source('cwe', '_dlt_loads') }} as completed
where completed.status = 0
{% if selection['mode'] == 'load_ids' %}
    and cast(completed.load_id as varchar) in (
        {% for load_id in selection['load_ids'] %}
            {{ sql_string(load_id) }}{% if not loop.last %},{% endif %}
        {% endfor %}
    )
{% elif selection['mode'] in ['exact', 'date_range', 'after'] %}
    and exists (
        select 1
        from load_partitions as partition
        where partition.load_id = cast(completed.load_id as varchar)
        {% if selection['mode'] == 'exact' %}
            and partition.load_date = date {{ sql_string(selection['load_date']) }}
            and partition.load_id = {{ sql_string(selection['load_id']) }}
        {% elif selection['mode'] == 'date_range' %}
            and partition.load_date between
                date {{ sql_string(selection['start_date']) }}
                and date {{ sql_string(selection['end_date']) }}
        {% else %}
            and (
                partition.load_date > date {{ sql_string(selection['load_date']) }}
                or (
                    partition.load_date = date {{ sql_string(selection['load_date']) }}
                    and cast(partition.load_id as decimal(38, 9))
                        > cast({{ sql_string(selection['load_id']) }} as decimal(38, 9))
                )
            )
        {% endif %}
    )
{% elif selection['mode'] == 'latest' %}
qualify row_number() over (
    order by completed.inserted_at desc, completed.load_id desc
) = 1
{% endif %}
