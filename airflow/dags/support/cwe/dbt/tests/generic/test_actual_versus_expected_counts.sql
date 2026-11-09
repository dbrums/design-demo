{% test test_actual_versus_expected_counts(model, col_expected) %}
    with actual as (
        select count(*) as actual_count from {{ model }}
    ),
    expected as (
        select coalesce(max({{ col_expected }}), -1) as expected_count
        from {{ source('cwe', 'version') }}
    )
    select
        actual.actual_count,
        expected.expected_count
    from
        actual
    cross join expected
    where
        actual.actual_count != expected.expected_count
{% endtest %}
