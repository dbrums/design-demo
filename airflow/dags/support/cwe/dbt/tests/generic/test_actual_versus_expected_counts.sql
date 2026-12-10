{% test test_actual_versus_expected_counts(model, col_expected) %}
    with selected as (
        select load_id
        from {{ ref('cyber_dbt', 'selected_loads') }}
        where source_name = 'cwe'
    ),

    actual as (
        select
            cast(source_rows.load_id as varchar) as load_id,
            count(*) as actual_count
        from {{ model }} as source_rows
        where {{ cyber_dbt.selected_load_predicate('cwe', 'source_rows') }}
        group by 1
    ),

    expected as (
        select
            cast(source_version.load_id as varchar) as load_id,
            cast(source_version.{{ col_expected }} as bigint) as expected_count
        from {{ source('cwe', 'version') }} as source_version
        where {{ cyber_dbt.selected_load_predicate('cwe', 'source_version') }}
    )

    select
        selected.load_id,
        coalesce(actual.actual_count, 0) as actual_count,
        expected.expected_count
    from selected
    left join actual on selected.load_id = actual.load_id
    left join expected on selected.load_id = expected.load_id
    where expected.expected_count is null
        or coalesce(actual.actual_count, 0) != expected.expected_count

    union all

    select null as load_id, 0 as actual_count, null as expected_count
    where not exists (select 1 from selected)
{% endtest %}
