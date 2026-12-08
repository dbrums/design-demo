{% macro get_column_names() %}
    {# dbt-duckdb 1.11's contract INSERT helper ignores column quote metadata. #}
    ({{ dbt.default__get_column_names() }})
{% endmacro %}
