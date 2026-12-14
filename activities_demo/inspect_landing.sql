-- Open the developer's activities.duckdb before running this script.
set variable activities_landing_path = (
    select coalesce(
        parse_dirpath(path) || '/landing/activities',
        error('Open the developer activities.duckdb file before running this script.')
    )
    from duckdb_databases()
    where database_name = current_database()
);

create or replace table raw.activities as
select activity.*
from read_json_auto(
    getvariable('activities_landing_path') || '/activities/load_date=*/load_id=*/*.jsonl*',
    hive_partitioning = true,
    hive_types = {'load_id': 'VARCHAR'}
) as activity;
-- semi join read_json(
--     getvariable('activities_landing_path') || '/_dlt_loads/*.jsonl*',
--     columns = {'load_id': 'VARCHAR', 'status': 'BIGINT'}
-- ) as loads on activity.load_id = loads.load_id and loads.status = 0;

select zone, count(*) as activities
from raw.activities
group by zone
order by zone;
