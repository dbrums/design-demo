select *
from {{ ref('stg_activities') }}
where score not between 0.0 and 100.0
    or not (
        (activity_type = 'quiz' and activity_subtype in ('A', 'B'))
        or (activity_type = 'practice' and activity_subtype in ('C', 'D'))
    )
    or completed_at > loaded_at
    or loaded_at > updated_at
