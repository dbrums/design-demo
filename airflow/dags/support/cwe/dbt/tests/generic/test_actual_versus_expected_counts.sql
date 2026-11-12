{% test test_actual_versus_expected_counts(model, col_expected) %}
    with current_load as (
        select load_id from {{ ref('current_cwe_load') }}
    ),
    actual as (
        select count(*) as actual_count
        from {{ model }} as source_rows
        inner join current_load
            on source_rows._dlt_load_id = current_load.load_id
    ),
    expected as (
        select
            coalesce(
                max(cast(source_version.{{ col_expected }} as bigint)),
                -1
            ) as expected_count
        from {{ source('cwe', 'version') }} as source_version
        inner join current_load
            on source_version._dlt_load_id = current_load.load_id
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
