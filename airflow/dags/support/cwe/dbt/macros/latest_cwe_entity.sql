{% macro latest_cwe_entity(relation_alias, entity_column) %}
qualify dense_rank() over (
    partition by {{ relation_alias }}.{{ entity_column }}
    order by
        {{ relation_alias }}.load_date desc,
        try_cast({{ relation_alias }}.load_id as decimal(38, 9)) desc nulls last,
        {{ relation_alias }}.load_id desc
) = 1
{% endmacro %}
