{% set batch_id = var('append_batch_id', none) %}
{% if batch_id is none %}
    {% set publish = {'enabled': true, 'destination': 'oracle', 'strategy': 'merge', 'unique_key': ['id']} %}
{% else %}
    {% set publish = {'enabled': true, 'destination': 'oracle', 'strategy': 'append', 'append_batch_id': batch_id} %}
{% endif %}
{{ config(materialized='view', alias=var('publication_table'), meta={'publish': publish}) }}

select
    cast(id as integer) as id,
    cast(label as varchar) as label
from read_json_auto(
    '{{ env_var("PUBLISHER_LANDING_PATH") }}/events/load_date=*/load_id=*/*.jsonl*',
    hive_partitioning = true
)
where load_id in (
    {% for load_id in var('load_ids') %}
        '{{ load_id }}'{% if not loop.last %},{% endif %}
    {% endfor %}
)
