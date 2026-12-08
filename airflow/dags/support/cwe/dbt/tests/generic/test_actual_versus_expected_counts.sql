{% test test_actual_versus_expected_counts(model, col_expected) %}
    with actual as (
        select count(*) as actual_count
        from {{ model }} as source_rows
        where {{ cyber_dbt.selected_load_predicate('cwe', 'source_rows') }}
    ),
    expected as (
        select
            coalesce(
                max(cast(source_version.{{ col_expected }} as bigint)),
                -1
            ) as expected_count
        from {{ source('cwe', 'version') }} as source_version
        where {{ cyber_dbt.selected_load_predicate('cwe', 'source_version') }}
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
