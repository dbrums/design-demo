{% macro selected_load(source_name) %}
    {# Parsing records dependencies, including during source freshness. Resolve and
       validate transform selections only when compiling/executing model SQL. #}
    {% if not execute %}
        {{ return({'mode': 'all'}) }}
    {% endif %}
    {% set selections = var('load_selection', {}) %}
    {% if selections is not mapping or source_name not in selections %}
        {{ exceptions.raise_compiler_error(
            "load_selection requires an entry for source " ~ source_name
        ) }}
    {% endif %}
    {% set selection = selections[source_name] %}

    {% if selection is not mapping %}
        {{ exceptions.raise_compiler_error(
            "load_selection." ~ source_name ~ " must be a dictionary"
        ) }}
    {% endif %}
    {% set mode = selection.get('mode') %}
    {% if mode not in [
        'latest', 'exact', 'date_range', 'load_ids', 'all', 'after', 'lookback'
    ] %}
        {{ exceptions.raise_compiler_error(
            "load_selection." ~ source_name ~ ".mode must be latest, exact, "
            ~ "date_range, load_ids, all, after, or lookback"
        ) }}
    {% endif %}
    {% if mode == 'load_ids' %}
        {{ cyber_dbt.require_selection_fields(selection, ['load_ids']) }}
        {% set load_ids = selection['load_ids'] %}
        {% if load_ids is string or load_ids is not sequence or load_ids | length == 0 %}
            {{ exceptions.raise_compiler_error(
                "load_selection.load_ids must be a non-empty list"
            ) }}
        {% endif %}
    {% elif mode in ['exact', 'after'] %}
        {{ cyber_dbt.require_selection_fields(selection, ['load_date', 'load_id']) }}
    {% elif mode == 'date_range' %}
        {{ cyber_dbt.require_selection_fields(selection, ['start_date', 'end_date']) }}
    {% elif mode == 'lookback' %}
        {{ cyber_dbt.require_selection_fields(selection, ['days']) }}
        {% if selection['days'] is not integer or selection['days'] < 0 %}
            {{ exceptions.raise_compiler_error(
                "load_selection." ~ source_name
                ~ ".days must be a non-negative integer"
            ) }}
        {% endif %}
        {% set today = run_started_at.astimezone(modules.pytz.timezone('UTC')).date() %}
        {{ return({
            'mode': 'date_range',
            'start_date': (today - modules.datetime.timedelta(days=selection['days'])).isoformat(),
            'end_date': today.isoformat()
        }) }}
    {% endif %}
    {{ return(selection) }}
{% endmacro %}


{% macro selected_load_predicate(source_name, relation_alias) %}
    {% set selection = cyber_dbt.selected_load(source_name) %}
    {% set mode = selection['mode'] %}

    {# ref establishes a dependency before querying the frozen completed IDs. #}
    {% set selected = ref('cyber_dbt', 'selected_loads') %}
    {% if execute and flags.WHICH in ['build', 'run', 'test'] %}
        {% set load_query %}
            select load_id from {{ selected }}
            where source_name = {{ cyber_dbt.sql_string(source_name) }}
            order by load_id
        {% endset %}
        {% set loads = run_query(load_query) %}
        {% if mode == 'latest' and loads | length == 0 %}
            {{ exceptions.raise_compiler_error(
                "No completed dlt load was found for source " ~ source_name
            ) }}
        {% endif %}
        {% if loads | length == 0 %}
            false
        {% else %}
            {{ relation_alias }}.load_id in (
                {% for row in loads.rows %}
                    {{ cyber_dbt.sql_string(row[0]) }}{% if not loop.last %},{% endif %}
                {% endfor %}
            )
        {% endif %}
    {% else %}
        false
    {% endif %}
{% endmacro %}


{% macro resolve_selected_loads(source_name, landing_path) %}
    {% set selection = cyber_dbt.selected_load(source_name) %}
    select distinct
        {{ cyber_dbt.sql_string(source_name) }} as source_name,
        cast(completed.load_id as varchar) as load_id
    from {{ source(source_name, '_dlt_loads') }} as completed
    where completed.status = 0
    {% if selection['mode'] == 'load_ids' %}
        and cast(completed.load_id as varchar) in (
            {% for load_id in selection['load_ids'] %}
                {{ cyber_dbt.sql_string(load_id) }}{% if not loop.last %},{% endif %}
            {% endfor %}
        )
    {% elif selection['mode'] in ['exact', 'date_range', 'after'] %}
        and exists (
            select 1
            from (
                select distinct
                    regexp_extract(file, '/load_id=([^/]+)/', 1) as load_id,
                    cast(regexp_extract(file, '/load_date=([^/]+)/', 1) as date) as load_date
                from glob({{ cyber_dbt.sql_string(
                    landing_path ~ '/*/load_date=*/load_id=*/*.jsonl*'
                ) }})
            ) as partition
            where partition.load_id = cast(completed.load_id as varchar)
            {% if selection['mode'] == 'exact' %}
                and partition.load_date = date {{ cyber_dbt.sql_string(selection['load_date']) }}
                and partition.load_id = {{ cyber_dbt.sql_string(selection['load_id']) }}
            {% elif selection['mode'] == 'date_range' %}
                and partition.load_date between
                    date {{ cyber_dbt.sql_string(selection['start_date']) }}
                    and date {{ cyber_dbt.sql_string(selection['end_date']) }}
            {% else %}
                and (
                    partition.load_date > date {{ cyber_dbt.sql_string(selection['load_date']) }}
                    or (
                        partition.load_date = date {{ cyber_dbt.sql_string(selection['load_date']) }}
                        and cast(partition.load_id as decimal(38, 9))
                            > cast({{ cyber_dbt.sql_string(selection['load_id']) }} as decimal(38, 9))
                    )
                )
            {% endif %}
        )
    {% elif selection['mode'] == 'latest' %}
    qualify row_number() over (
        order by completed.inserted_at desc, completed.load_id desc
    ) = 1
    {% endif %}
{% endmacro %}


{% macro require_selection_fields(selection, required_fields) %}
    {% for field in required_fields %}
        {% if selection.get(field, none) is none %}
            {{ exceptions.raise_compiler_error(
                "load_selection mode " ~ selection['mode']
                ~ " requires " ~ field
            ) }}
        {% endif %}
    {% endfor %}
{% endmacro %}


{% macro sql_string(value) %}
    '{{ value | string | replace("'", "''") }}'
{% endmacro %}
