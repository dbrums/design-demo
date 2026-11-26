{% macro get_column_names() %}
    {# dbt-duckdb 1.11's contract INSERT helper ignores column quote metadata.
       Reuse dbt's quote-aware implementation for the reserved "references" field. #}
    ({{ dbt.default__get_column_names() }})
{% endmacro %}
