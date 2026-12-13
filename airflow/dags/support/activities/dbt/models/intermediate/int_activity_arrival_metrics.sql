with arrival_history as (
    select
        zone,
        date_trunc('day', first_arrived_at) as arrival_day_at,
        date_diff('second', updated_at at time zone 'UTC', first_arrived_at) / 3600.0
            as lag_hours,
        updated_at > max(updated_at) over (
            partition by zone, activity_id
            order by first_arrived_at
            groups between unbounded preceding and 1 preceding
        ) as is_revision
    from {{ ref('stg_activities') }}
)

select
    md5(to_json(row(zone, arrival_day_at))) as activity_arrival_pk,
    zone,
    arrival_day_at,
    quantile_cont(lag_hours, 0.95) as lag_p95_hours,
    100.0 * count(*) filter (where is_revision) / count(*) as correction_pct
from arrival_history
group by zone, arrival_day_at
