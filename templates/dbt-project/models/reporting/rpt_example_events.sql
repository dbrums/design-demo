select event_pk
from {{ ref('stg_example_events') }}
