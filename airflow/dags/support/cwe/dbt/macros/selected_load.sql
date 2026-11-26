{% macro selected_load() %}
    {% set selection = var('load_selection', {'mode': 'latest'}) %}

    {% if selection is not mapping %}
        {{ exceptions.raise_compiler_error(
            "load_selection must be a dictionary"
        ) }}
    {% endif %}
    {% set mode = selection.get('mode') %}
    {% if mode not in [
        'latest', 'exact', 'date_range', 'load_ids', 'all', 'after'
    ] %}
        {{ exceptions.raise_compiler_error(
            "load_selection.mode must be latest, exact, date_range, "
            ~ "load_ids, all, or after"
        ) }}
    {% endif %}
    {% if mode == 'load_ids' %}
        {{ require_selection_fields(selection, ['load_ids']) }}
        {% set load_ids = selection['load_ids'] %}
        {% if load_ids is string or load_ids is not sequence or load_ids | length == 0 %}
            {{ exceptions.raise_compiler_error(
                "load_selection.load_ids must be a non-empty list"
            ) }}
        {% endif %}
    {% elif mode in ['exact', 'after'] %}
        {{ require_selection_fields(selection, ['load_date', 'load_id']) }}
    {% elif mode == 'date_range' %}
        {{ require_selection_fields(selection, ['start_date', 'end_date']) }}
    {% endif %}
    {{ return(selection) }}
{% endmacro %}


{% macro selected_load_predicate(relation_alias) %}
    {% set selection = selected_load() %}
    {% set mode = selection['mode'] %}

    {# ref establishes a dependency before querying the frozen completed IDs. #}
    {% set selected = ref('selected_loads') %}
    {% if execute and flags.WHICH in ['build', 'run', 'test'] %}
        {% set loads = run_query('select load_id from ' ~ selected ~ ' order by load_id') %}
        {% if mode == 'latest' and loads | length == 0 %}
            {{ exceptions.raise_compiler_error(
                "No completed dlt load was found in the CWE landing area"
            ) }}
        {% endif %}
        {% if loads | length == 0 %}
            false
        {% else %}
            {{ relation_alias }}.load_id in (
                {% for row in loads.rows %}
                    {{ sql_string(row[0]) }}{% if not loop.last %},{% endif %}
                {% endfor %}
            )
        {% endif %}
    {% else %}
        false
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
