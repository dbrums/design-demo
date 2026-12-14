"""Prepare the learning activities demo from the repository root with Invoke."""

import json
import os
import shutil
import sqlite3
import subprocess
from collections.abc import Iterator
from contextlib import closing, contextmanager
from fcntl import LOCK_EX, flock
from pathlib import Path

from invoke import task
from invoke.exceptions import Exit

from activities_demo import project
from activities_demo.fixtures import prepare_fixtures, write_fixture
from activities_demo.oracle import create_target, reset_targets

DEMO = Path(__file__).resolve().parent
ROOT = DEMO.parent
SUPPORT = ROOT / "airflow/dags/support"
INGEST_SOURCE = DEMO / "ingest.py"
WORKSPACE = Path(os.environ.get("ACTIVITIES_WORKSPACE", ROOT)).resolve()
FIXTURES = DEMO / "fixtures"
PROJECT = SUPPORT / "activities/dbt"
SOURCE = WORKSPACE / "activities_source_data"
LAKE = WORKSPACE / "data_lake"
DEV_LAKE = WORKSPACE / "data_lake_local"
LANDING = LAKE / "landing/activities"
DATABASE = LAKE / "activities.duckdb"
ARCHIVE = LAKE / "activities-before-key-fix.duckdb"
BATCHES = tuple(f"batch-{step}.jsonl" for step in ("0001", "0002", "0003"))
CASES = ("score", "volume", "mix")


@contextmanager
def demo_lock() -> Iterator[None]:
    DEMO.mkdir(parents=True, exist_ok=True)
    with (DEMO / ".lock").open("a") as lock:
        flock(lock, LOCK_EX)
        try:
            yield
        except (FileNotFoundError, ValueError) as exc:
            raise Exit(str(exc)) from exc


def check_project() -> None:
    if not (PROJECT / "dbt_project.yml").is_file():
        raise Exit(f"Run Copier to create the Activities dbt project at {PROJECT}.")


def airflow_cli(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            [str(ROOT / "airflow/.venv/bin/airflow"), *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise Exit(f"Could not check Activities runs in Airflow. {exc}") from exc


def empty_local_airflow_database(env: dict[str, str]) -> bool:
    result = airflow_cli(env, "config", "get-value", "database", "sql_alchemy_conn")
    url = result.stdout.strip()
    if result.returncode or not url.startswith("sqlite:////") or "?" in url:
        return False
    database = Path(url.removeprefix("sqlite:///"))
    if not database.exists():
        return True
    try:
        with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as conn:
            table = conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table'")
            return table.fetchone() is None
    except sqlite3.Error:
        return False


def require_idle(*, allow_uninitialized: bool = False) -> None:
    env = os.environ.copy()
    env.setdefault("AIRFLOW_HOME", str(DEMO / "rehearsal/airflow"))
    for state in ("queued", "running"):
        result = airflow_cli(
            env,
            "dags",
            "list-runs",
            "activities_ingest",
            "--state",
            state,
            "-o",
            "json",
        )
        if result.returncode:
            detail = "\n".join(
                part.strip() for part in (result.stdout, result.stderr) if part.strip()
            )
            if allow_uninitialized and (
                "DAG: activities_ingest does not exist in 'dag' table" in detail
                or (
                    "Database migration required" in detail
                    and empty_local_airflow_database(env)
                )
            ):
                return
            raise Exit(f"Could not check Activities runs in Airflow.\n{detail}")
        output = result.stdout.strip()
        payload = output[output.index("\n[") + 1 :] if "\n[" in output else output
        if json.loads(payload):
            raise Exit(f"Wait for the {state} Activities run to finish.")


def publish_fixture(fixture: Path, name: str) -> None:
    write_fixture(SOURCE / name, fixture.read_bytes())


def install_dependencies() -> None:
    subprocess.run(
        [
            str(ROOT / ".venv/bin/dbt"),
            "--log-path",
            str(DEV_LAKE / "dbt/logs"),
            "deps",
            "--project-dir",
            str(PROJECT),
        ],
        check=True,
    )


@task
def prepare(_context):
    """Generate the numbered JSONL batches and Elementary fixtures."""
    with demo_lock():
        prepare_fixtures(FIXTURES)
    print(f"Fixtures ready at {FIXTURES}")


@task(help={"step": "Batch number 0001, 0002, or 0003"})
def release(_context, step):
    """Copy one numbered batch to the Activities source folder."""
    batch = f"batch-{step}.jsonl"
    if batch not in BATCHES:
        raise Exit("Supply --step=0001, 0002, or 0003.")
    with demo_lock():
        if not (FIXTURES / batch).is_file():
            raise Exit("Run prepare to generate the Activities fixtures.")
        if any(
            not (SOURCE / prior).is_file() for prior in BATCHES[: BATCHES.index(batch)]
        ):
            raise Exit("Release the preceding batches first.")
        publish_fixture(FIXTURES / batch, batch)
    print(f"Released {SOURCE / batch}")


@task
def install_ingest(_context):
    """Copy the Activities dlt source into the DAG support directory."""
    with demo_lock():
        target = SUPPORT / "activities/ingest.py"
        write_fixture(target, INGEST_SOURCE.read_bytes())
    print(f"Installed {target}")


@task
def setup_local_duckdb(_context):
    """Create the developer's DuckDB database and raw schema for inspection."""
    import duckdb

    database = DEV_LAKE / "activities.duckdb"
    with demo_lock():
        DEV_LAKE.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(database)) as connection:
            connection.execute("create schema if not exists raw")
    print(f"Developer DuckDB is ready at {database}")


@task
def install_models(_context):
    """Add the initial Activities SQL and documentation to the Copier project."""
    check_project()
    with demo_lock():
        if not (PROJECT / project.STAGING / "stg_example_events.sql").is_file():
            raise Exit("The Activities models are already installed.")
        project.install_models(PROJECT)


@task
def install_tests(_context):
    """Add the reviewed staging and reporting tests and install dbt-utils."""
    check_project()
    with demo_lock():
        project.add_tests(PROJECT)
        project.add_package(PROJECT, "dbt-labs/dbt_utils")
        install_dependencies()


@task
def create_initial_table(_context):
    """Create the initial Oracle reporting and publication watermark tables."""
    create_target("initial")


@task
def repair_key(_context):
    """Deploy the zone key and prepare fresh DuckDB and Oracle targets."""
    check_project()
    with demo_lock():
        require_idle()
        create_target("key_repair")
        if DATABASE.exists() and not ARCHIVE.exists():
            import duckdb

            with duckdb.connect(str(DATABASE)) as connection:
                connection.execute("CHECKPOINT")
            DATABASE.rename(ARCHIVE)
        project.repair_key(PROJECT)


@task
def include_fall(_context):
    """Remove the Winter filter before replaying the first load."""
    check_project()
    with demo_lock():
        require_idle()
        project.include_fall(PROJECT)


@task
def install_aggregate(_context):
    """Add the Python aggregate, reporting model, and Oracle table."""
    check_project()
    with demo_lock():
        require_idle()
        create_target("aggregate")
        project.add_aggregate(PROJECT)


@task(help={"case": "score, volume, or mix"})
def install_elementary(_context, case="score"):
    """Add Elementary and release Batch 4 with its training history."""
    check_project()
    if case not in CASES:
        raise Exit(f"Choose an anomaly case from {', '.join(CASES)}.")
    fixture = FIXTURES / "anomalies" / case / "batch-0004.jsonl"
    history = sorted((FIXTURES / "baseline").glob("day-*.jsonl"))
    if not fixture.is_file() or not history:
        raise Exit("Run prepare to generate the anomaly fixtures.")
    with demo_lock():
        require_idle()
        if (SOURCE / fixture.name).exists() and (
            SOURCE / fixture.name
        ).read_bytes() != fixture.read_bytes():
            raise Exit(
                "Batch 4 has already been released with a different anomaly case."
            )
        project.add_elementary(PROJECT)
        install_dependencies()
        for file in history:
            # These sort between Batch 3 and Batch 4 for the dlt filename cursor.
            publish_fixture(file, f"batch-0004-{file.name}")
        publish_fixture(fixture, fixture.name)
    print(
        f"Released {fixture.name} and {len(history)} training files "
        f"for the {case} case."
    )


@task(
    help={
        "load-ids": "Comma-separated load IDs from the successful Airflow ingest tasks"
    }
)
def replay_conf(_context, load_ids):
    """Print the configuration for a manual Airflow replay."""
    import duckdb

    requested = list(dict.fromkeys(value.strip() for value in load_ids.split(",")))
    if not all(requested):
        raise Exit("Supply non-empty dlt load IDs.")
    markers = LANDING / "_dlt_loads"
    if not any(markers.glob("*.jsonl*")):
        raise Exit("No dlt completion markers found for Activities.")
    with duckdb.connect() as connection:
        completed = connection.execute(
            """
            select distinct load_id
            from read_json(?, columns = {'load_id': 'VARCHAR', 'status': 'BIGINT'})
            where status = 0
            """,
            [str(markers / "*.jsonl*")],
        ).fetchall()
    missing = set(requested) - {load_id for (load_id,) in completed}
    if missing:
        raise Exit(f"No completed Activities loads for {', '.join(sorted(missing))}.")
    print(
        json.dumps(
            {
                "run_mode": "replay",
                "load_selection": {
                    "activities": {"mode": "load_ids", "load_ids": requested}
                },
            }
        )
    )


@task(
    help={"oracle": "Drop the three Activities demo tables and clear their watermarks"}
)
def reset(_context, oracle=False):
    """Clear released data and archive the dbt project for a fresh Copier run."""
    with demo_lock():
        require_idle(allow_uninitialized=True)
        if oracle:
            reset_targets()
        for directory in (
            SOURCE,
            LANDING,
            LAKE / "dlt/activities",
            LAKE / "dbt/activities_ingest",
            DEV_LAKE,
        ):
            if directory.exists():
                shutil.rmtree(directory)
        for database in (DATABASE, ARCHIVE):
            database.unlink(missing_ok=True)
            database.with_suffix(".duckdb.wal").unlink(missing_ok=True)
        if PROJECT.exists():
            from tempfile import mkdtemp

            archive = Path(mkdtemp(prefix="previous-", dir=DEMO)) / "dbt"
            PROJECT.rename(archive)
            print(f"Previous dbt project archived at {archive}")
    print(f"Prepared fixtures are at {FIXTURES}")
