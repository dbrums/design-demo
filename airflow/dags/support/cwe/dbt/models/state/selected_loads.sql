{{ config(
    materialized='table',
    schema='pipeline_state',
    tags=['cwe_reporting']
) }}

{{ resolve_selected_loads('cwe', env_var('DLT_LANDING_PATH')) }}
