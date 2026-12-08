{% set landing_paths = var('landing_path_env_vars', {}) %}

{% if landing_paths is not mapping or not landing_paths %}
    {% if execute %}
        {{ exceptions.raise_compiler_error(
            'Set vars.cyber_dbt.landing_path_env_vars to a mapping of source names to landing-path environment variables'
        ) }}
    {% endif %}
    select cast(null as varchar) as source_name, cast(null as varchar) as load_id
    where false
{% else %}
    {% for source_name, path_env_var in landing_paths.items() %}
        select * from (
            {{ cyber_dbt.resolve_selected_loads(source_name, env_var(path_env_var)) }}
        ) as completed_source_{{ loop.index }}
        {% if not loop.last %}union all{% endif %}
    {% endfor %}
{% endif %}
