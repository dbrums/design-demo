{% macro selected_load() %}
    {% set selection = var('load_selection', {'mode': 'latest'}) %}

    {% if selection is not mapping %}
        {{ exceptions.raise_compiler_error(
            "load_selection must be a dictionary"
        ) }}
    {% endif %}
    {% set mode = selection.get('mode') %}
    {% if mode not in ['latest', 'exact', 'date_range', 'load_ids', 'all', 'after'] %}
        {{ exceptions.raise_compiler_error(
            "load_selection.mode must be latest, exact, date_range, "
            ~ "load_ids, all, or after"
        ) }}
    {% endif %}
    {% if mode != 'latest' %}
        {{ return(selection) }}
    {% endif %}

    {% if execute and flags.WHICH in ['build', 'run', 'test'] %}
        {% set latest_load_query %}
            select
                cast(inserted_at as date) as load_date,
                cast(load_id as varchar) as load_id
            from {{ source('cwe', '_dlt_loads') }}
            where status = 0
            order by inserted_at desc, load_id desc
            limit 1
        {% endset %}
        {% set latest_load = run_query(latest_load_query) %}
        {% if latest_load | length == 0 %}
            {{ exceptions.raise_compiler_error(
                "No completed dlt load was found in the CWE landing area"
            ) }}
        {% endif %}
        {{ return({
            'mode': 'exact',
            'load_date': latest_load.columns[0][0],
            'load_id': latest_load.columns[1][0]
        }) }}
    {% endif %}

    {{ return({
        'mode': 'exact',
        'load_date': '1970-01-01',
        'load_id': '__parse_only__'
    }) }}
{% endmacro %}


{% macro selected_load_predicate(relation_alias) %}
    {% set selection = selected_load() %}
    {% set mode = selection['mode'] %}

    {% if mode == 'exact' %}
        {{ require_selection_fields(selection, ['load_date', 'load_id']) }}
        {{ relation_alias }}.load_date = date {{ sql_string(selection['load_date']) }}
        and {{ relation_alias }}.load_id = {{ sql_string(selection['load_id']) }}
    {% elif mode == 'date_range' %}
        {{ require_selection_fields(selection, ['start_date', 'end_date']) }}
        {{ relation_alias }}.load_date between
            date {{ sql_string(selection['start_date']) }}
            and date {{ sql_string(selection['end_date']) }}
    {% elif mode == 'load_ids' %}
        {{ require_selection_fields(selection, ['load_ids']) }}
        {% set load_ids = selection['load_ids'] %}
        {% if load_ids is string or load_ids is not sequence or load_ids | length == 0 %}
            {{ exceptions.raise_compiler_error(
                "load_selection.load_ids must be a non-empty list"
            ) }}
        {% endif %}
        {{ relation_alias }}.load_id in (
            {% for selected_id in load_ids %}
                {{ sql_string(selected_id) }}{% if not loop.last %},{% endif %}
            {% endfor %}
        )
    {% elif mode == 'all' %}
        true
    {% elif mode == 'after' %}
        {{ require_selection_fields(selection, ['load_date', 'load_id']) }}
        (
            {{ relation_alias }}.load_date > date {{ sql_string(selection['load_date']) }}
            or (
                {{ relation_alias }}.load_date = date {{ sql_string(selection['load_date']) }}
                and cast({{ relation_alias }}.load_id as decimal(38, 9))
                    > cast({{ sql_string(selection['load_id']) }} as decimal(38, 9))
            )
        )
    {% else %}
        {{ exceptions.raise_compiler_error(
            "Unsupported load selection mode: " ~ mode
        ) }}
    {% endif %}

    and exists (
        select 1
        from {{ source('cwe', '_dlt_loads') }} as completed_load
        where completed_load.status = 0
            and cast(completed_load.load_id as varchar) = {{ relation_alias }}.load_id
    )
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
