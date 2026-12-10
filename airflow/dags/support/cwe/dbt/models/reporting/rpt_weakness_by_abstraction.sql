select
    abstraction,
    weakness_count,
    abstraction_pk
from {{ ref('int_weakness_by_abstraction') }}
