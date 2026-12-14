from pathlib import Path

from airflow.dags.support.common.oracle import OracleSettings, oracle_connection

MIGRATIONS = Path(__file__).resolve().with_name("oracle_migrations")
WATERMARKS = "publication_watermarks"
TARGETS = {
    "initial": ("rpt_activities", "008_create_activities.sql"),
    "key_repair": ("rpt_activities_by_zone", "009_create_activities_by_zone.sql"),
    "aggregate": (
        "rpt_activity_score_summary",
        "010_create_activity_score_summary.sql",
    ),
}


def table_exists(cursor, table: str) -> bool:
    cursor.execute(
        "SELECT 1 FROM user_tables WHERE table_name = :name", name=table.upper()
    )
    return cursor.fetchone() is not None


def create_table(cursor, table: str, migration: Path) -> None:
    if table_exists(cursor, table):
        print(f"Oracle table {table} already exists.")
        return
    # SQL*Plus wrappers in the migration select the PDB. The reporting
    # connection already connects to that PDB as the table owner.
    ddl = "CREATE TABLE" + migration.read_text().split("CREATE TABLE", 1)[1]
    cursor.execute(ddl.split(";", 1)[0])
    print(f"Created Oracle table {table}.")


def create_target(step: str) -> None:
    with (
        oracle_connection(OracleSettings.from_env()) as connection,
        connection.cursor() as cursor,
    ):
        shared = MIGRATIONS.parents[1] / "oracle/migrations"
        create_table(
            cursor, WATERMARKS, shared / "006_create_publication_watermarks.sql"
        )
        target, migration = TARGETS[step]
        create_table(cursor, target, MIGRATIONS / migration)


def reset_targets() -> None:
    with oracle_connection(OracleSettings.from_env()) as connection:
        with connection.cursor() as cursor:
            has_watermarks = table_exists(cursor, WATERMARKS)
            for target, _ in TARGETS.values():
                if table_exists(cursor, target):
                    cursor.execute(f"DROP TABLE {target}")
                if has_watermarks:
                    cursor.execute(
                        "DELETE FROM publication_watermarks WHERE target_name = :name",
                        name=target,
                    )
        connection.commit()
