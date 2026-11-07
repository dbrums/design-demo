{% test test_actual_versus_expected_counts(model, col_expected) %}
    {% set sql_statement %}
    select {{ col_expected }} from {{ source('cwe', 'version') }}
    {% endset %}

    {% set expected_count = dbt_utils.get_single_value(sql_statement, default=-1) %}

    with actual as (
        select count(*) as actual_count from {{ model }}
    )
    select
        *
    from
        actual
    where
        actual_count != {{ expected_count }}
{% endtest %}
