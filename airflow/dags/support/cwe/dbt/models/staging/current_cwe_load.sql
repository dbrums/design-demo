{{ config(materialized='ephemeral') }}

select cast(loads.load_id as varchar) as load_id
from {{ source('cwe', '_dlt_loads') }} as loads
where loads.status = 0
qualify row_number() over (
    order by loads.inserted_at desc, loads.load_id desc
) = 1
