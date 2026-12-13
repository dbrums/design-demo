{% macro activities_model_version() %}
    {% set version = env_var('ACTIVITIES_MODEL', 'guid_winter') %}
    {% if version not in ['guid_winter', 'zone_winter', 'zone_all', 'zone_all_with_aggregate', 'anomaly'] %}
        {{ exceptions.raise_compiler_error('Unknown Activities model version: ' ~ version) }}
    {% endif %}
    {{ return(version) }}
{% endmacro %}
