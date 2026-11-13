{% macro selected_load() %}
    {% set load_id = var('load_id', none) %}
    {% set load_date = var('load_date', none) %}

    {% if (load_id is none) != (load_date is none) %}
        {{ exceptions.raise_compiler_error(
            "load_id and load_date must be supplied together"
        ) }}
    {% endif %}

    {% if load_id is not none %}
        {{ return({'load_id': load_id, 'load_date': load_date}) }}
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
            'load_date': latest_load.columns[0][0],
            'load_id': latest_load.columns[1][0]
        }) }}
    {% endif %}

    {{ return({'load_date': '1970-01-01', 'load_id': '__parse_only__'}) }}
{% endmacro %}


{% macro selected_load_predicate(relation_alias) %}
    {% set load = selected_load() %}
    {{ relation_alias }}.load_date = date '{{ load["load_date"] | replace("'", "''") }}'
    and {{ relation_alias }}.load_id = '{{ load["load_id"] | replace("'", "''") }}'
{% endmacro %}
