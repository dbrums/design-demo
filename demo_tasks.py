"""Run the learning activities demo from the repository root with Invoke."""

import json
import os
import shutil
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from fcntl import LOCK_EX, flock
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from time import monotonic, sleep
from uuid import uuid4

from invoke import task
from invoke.exceptions import Exit

from tooling.activities_demo.fixtures import prepare_fixtures, write_fixture
from tooling.activities_demo.project import prepare_project

PROJECT_ROOT = Path(__file__).resolve().parent
DBT_PROJECT = PROJECT_ROOT / "airflow/dags/support/activities/dbt"
PROFILE_PROJECT = PROJECT_ROOT / "tooling/activities_demo/dbt_profile"
BIN = PROJECT_ROOT / ".venv/bin"
WORKSPACE = Path(os.environ.get("ACTIVITIES_WORKSPACE", PROJECT_ROOT)).resolve()
DEMO = WORKSPACE / "activities_demo"
FIXTURES = Path(os.environ.get("ACTIVITIES_FIXTURES_DIR", DEMO / "fixtures")).resolve()
DEMO_PROJECT = DEMO / "project"
STATE = DEMO / "state"
SOURCE = WORKSPACE / "activities_source_data"
DATA_LAKE = WORKSPACE / "data_lake"
LANDING = DATA_LAKE / "landing/activities"
DATABASE = DATA_LAKE / "activities.duckdb"
DLT_STATE = DATA_LAKE / "dlt/activities"
DBT_RUNS = DATA_LAKE / "dbt/activities_ingest"
PENDING = STATE / "pending.json"
SCENE = STATE / "scene"
DAG_ID = "activities_ingest"
STEPS = ("0001", "0002", "0003")
BATCHES = tuple(f"batch-{step}.jsonl" for step in STEPS)


@contextmanager
def demo_lock() -> Iterator[None]:
    DEMO.mkdir(parents=True, exist_ok=True)
    with (DEMO / ".lock").open("a") as lock:
        flock(lock, LOCK_EX)
        yield


def airflow(*args: str) -> str:
    env = os.environ.copy()
    env["ACTIVITIES_WORKSPACE"] = str(WORKSPACE)
    env.setdefault("AIRFLOW_HOME", str(PROJECT_ROOT / "airflow/.airflow-home"))
    env.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(PROJECT_ROOT / "airflow/dags"))
    env.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    try:
        result = subprocess.run(
            [str(PROJECT_ROOT / "airflow/.venv/bin/airflow"), *args],
            cwd=PROJECT_ROOT,
            env=env,
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except FileNotFoundError as exc:
        raise Exit(
            "Sync the Airflow environment with uv sync --project airflow --locked."
        ) from exc
    except subprocess.CalledProcessError as exc:
        raise Exit((exc.stderr or exc.stdout).strip(), code=exc.returncode) from exc
    except subprocess.TimeoutExpired as exc:
        raise Exit(f"Airflow command timed out: {' '.join(args)}") from exc
    return result.stdout.strip()


def dag_state(run_id: str) -> str:
    output = airflow("dags", "state", DAG_ID, run_id)
    # The CLI prints the run state followed by its JSON conf when present.
    return output.rsplit("\n", 1)[-1].partition(",")[0].strip()


def wait_for_run(run_id: str, timeout: int) -> str:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        state = dag_state(run_id)
        if state in ("success", "failed"):
            return state
        sleep(1)
    raise Exit(f"Timed out waiting for {run_id}. Run the same step to resume waiting.")


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, record: dict) -> None:
    write_fixture(path, (json.dumps(record, indent=2) + "\n").encode())


def release(batch: str) -> None:
    fixture = FIXTURES / batch
    if not fixture.is_file():
        raise Exit("Run the prepare task before releasing batches.")
    SOURCE.mkdir(parents=True, exist_ok=True)
    target = SOURCE / batch
    if target.exists():
        if target.read_bytes() != fixture.read_bytes():
            raise Exit(f"Released file differs from the prepared fixture: {target}")
        return
    with TemporaryDirectory(dir=SOURCE) as directory:
        temporary = Path(directory) / batch
        shutil.copyfile(fixture, temporary)
        temporary.replace(target)


def demo_runs() -> Iterator[dict]:
    return map(read_json, (STATE / "runs").glob("*.json"))


def current_scene() -> str:
    return SCENE.read_text().strip() if SCENE.exists() else "initial"


def deploy_scene(scene: str) -> None:
    prepare_project(DBT_PROJECT, DEMO_PROJECT, scene)
    STATE.mkdir(parents=True, exist_ok=True)
    SCENE.write_text(scene + "\n", encoding="utf-8")


def check_deployment() -> None:
    configured = os.environ.get("ACTIVITIES_DBT_PROJECT_DIR")
    if not configured or Path(configured).resolve() != DEMO_PROJECT:
        raise Exit(f"Set ACTIVITIES_DBT_PROJECT_DIR={DEMO_PROJECT} in both terminals.")
    source = os.environ.get("ACTIVITIES_SOURCE_DATA_DIR")
    if source and Path(source).resolve() != SOURCE:
        raise Exit(f"Set ACTIVITIES_SOURCE_DATA_DIR={SOURCE} in both terminals.")


def transform_results(artifacts: list[Path]) -> list[dict]:
    results = [
        path / "run_results.json"
        for path in artifacts
        if path.parent.name.startswith("transform_try_")
        and (path / "run_results.json").is_file()
    ]
    if not results:
        return []
    latest = max(results, key=lambda path: int(path.parents[1].name.split("_")[-1]))
    return read_json(latest)["results"]


def guid_audit_failed(results: list[dict]) -> bool:
    failed = [
        result
        for result in results
        if result["status"] not in {"success", "pass", "warn"}
    ]
    return (
        len(failed) == 1
        and failed[0]["status"] == "fail"
        and failed[0]["unique_id"].startswith(
            "test.activities.unique_rpt_activities_activity_pk."
        )
    )


def require_idle() -> None:
    for state in ("queued", "running"):
        output = airflow("dags", "list-runs", DAG_ID, "--state", state, "-o", "json")
        # Airflow may print diagnostic lines before the JSON array.
        payload = output[output.index("\n[") + 1 :] if "\n[" in output else output
        if json.loads(payload):
            raise Exit(f"Wait for the {state} Activities run to finish.")


def dbt_command(
    command: str,
    *args: str,
    project: Path,
    database: Path,
    target: Path,
    landing: Path = LANDING,
) -> list[str]:
    return [
        "env",
        f"DUCKDB_PATH={database}",
        f"DLT_LANDING_PATH={landing}",
        str(BIN / "dbt"),
        command,
        *args,
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(DBT_PROJECT),
        "--target-path",
        str(target),
        "--log-path",
        str(target.parent / "logs"),
        "--no-send-anonymous-usage-stats",
        "--no-use-colors",
    ]


@task
def prepare(_context):
    """Prepare the JSONL batches and deploy the initial demo project."""
    with demo_lock():
        try:
            prepare_fixtures(FIXTURES)
            if not DEMO_PROJECT.is_dir():
                deploy_scene(current_scene())
        except ValueError as exc:
            raise Exit(str(exc)) from exc
    print(f"Fixtures ready at {FIXTURES}")


@task(help={"oracle": "Also clear the Activities Oracle tables and watermarks"})
def reset(_context, oracle=False):
    """Clear the activities source, landing and run state for a fresh rehearsal."""
    check_deployment()
    with demo_lock():
        require_idle()
        if oracle:
            from airflow.dags.support.common.oracle import (
                OracleSettings,
                oracle_connection,
            )

            with oracle_connection(OracleSettings.from_env()) as connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        "DELETE FROM publication_watermarks WHERE target_name IN "
                        "('rpt_activities', 'rpt_activities_by_zone', "
                        "'rpt_activities_anomaly')",
                    )
                    cursor.execute("DELETE FROM rpt_activities")
                    for table in (
                        "rpt_activities_by_zone",
                        "rpt_activity_score_summary",
                        "rpt_activities_anomaly",
                        "rpt_activity_score_anomaly",
                    ):
                        cursor.execute(
                            "SELECT 1 FROM user_tables WHERE table_name = :name",
                            name=table.upper(),
                        )
                        if cursor.fetchone():
                            cursor.execute(f"DELETE FROM {table}")
                connection.commit()
        for directory in (SOURCE, LANDING, DLT_STATE, DBT_RUNS, STATE):
            if directory.exists():
                shutil.rmtree(directory)
        for database in (DATABASE, DATA_LAKE / "activities-before-key-fix.duckdb"):
            database.unlink(missing_ok=True)
            database.with_suffix(".duckdb.wal").unlink(missing_ok=True)
        deploy_scene("initial")
    print(f"Activities working state cleared. Fixtures are at {FIXTURES}")


@task
def scaffold(_context):
    """Generate a scratch Activities project with Copier for the walkthrough."""
    DEMO.mkdir(parents=True, exist_ok=True)
    scratch = Path(mkdtemp(prefix="scaffold-", dir=DEMO))
    output = scratch / "activities/dbt"
    subprocess.run(
        [
            str(BIN / "copier"),
            "copy",
            "--defaults",
            "-d",
            "project_name=activities",
            "-d",
            "source_name=activities",
            "-d",
            "resource_name=activities",
            "-d",
            "resource_key=activity_id",
            str(PROJECT_ROOT / "templates/dbt-project"),
            str(output),
        ],
        check=True,
    )
    (scratch / "common").mkdir()
    (scratch / "common/dbt").symlink_to(
        DBT_PROJECT.parents[1] / "common/dbt", target_is_directory=True
    )
    print(f"Scratch project at {output}")


@task
def profile(_context):
    """Profile the developer's staging table with Testgen and fg-data-profiling."""
    from tooling.activities_demo.anomalies import land_local_batches

    batches = [FIXTURES / name for name in BATCHES]
    if not all(path.is_file() for path in batches):
        raise Exit("Run prepare to generate the numbered batches.")
    if not (PROFILE_PROJECT / "dbt_packages/testgen").is_dir():
        raise Exit(f"Run dbt deps --project-dir {PROFILE_PROJECT} to install Testgen.")
    with demo_lock():
        output = DEMO / "profiling"
        output.mkdir(exist_ok=True)
        scratch = DATA_LAKE / "activities_profile"
        source = output / "source"
        database = scratch / "activities.duckdb"
        landing = scratch / "landing/activities"
        land_local_batches(batches, source, scratch)
        subprocess.run(
            dbt_command(
                "run",
                "--select",
                "+stg_activities",
                "--vars",
                json.dumps({"load_selection": {"activities": {"mode": "all"}}}),
                project=DEMO_PROJECT,
                database=database,
                target=scratch / "dbt/staging",
                landing=landing,
            ),
            check=True,
        )
        suggestion = """{% do testgen.get_test_suggestions(
            api.Relation.create(
                schema='staging', identifier='stg_activities', type='table'),
            tests=['uniqueness', 'accepted_values', 'range', 'string_length']) %}"""
        testgen = dbt_command(
            "compile",
            "--quiet",
            "--inline",
            suggestion,
            project=PROFILE_PROJECT,
            database=database,
            target=scratch / "dbt/testgen",
            landing=landing,
        )
        with (output / "testgen.yml").open("w", encoding="utf-8") as report:
            subprocess.run(testgen, check=True, stdout=report)
        print(f"Testgen suggestions at {output / 'testgen.yml'}")
        subprocess.run(
            [
                "uv",
                "run",
                "--locked",
                "--script",
                str(PROJECT_ROOT / "tooling/profile_inventory.py"),
                "--database",
                str(database),
                "--relation",
                "staging.stg_activities",
                "--output-dir",
                str(output),
            ],
            check=True,
        )


@task
def conventions(_context):
    """Show dbt-bouncer rejecting an omitted Oracle merge key, then passing."""
    import yaml

    if not (DBT_PROJECT / "dbt_packages/cyber_dbt").is_dir():
        raise Exit(f"Run dbt deps --project-dir {DBT_PROJECT} to install cyber_dbt.")
    DEMO.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=DEMO) as directory:
        scratch = Path(directory) / "dbt"
        shutil.copytree(
            DBT_PROJECT,
            scratch,
            ignore=shutil.ignore_patterns("dbt_packages", "target", "logs"),
        )
        (scratch / "dbt_packages").symlink_to(
            DBT_PROJECT / "dbt_packages", target_is_directory=True
        )
        properties = scratch / "models/reporting/_reporting__models.yml"
        original = properties.read_text(encoding="utf-8")
        changed = yaml.safe_load(original)
        del changed["models"][0]["config"]["meta"]["publish"]["unique_key"]
        parse = dbt_command(
            "parse",
            project=scratch,
            database=scratch / "checks.duckdb",
            target=scratch / "target",
        )
        bouncer = [str(BIN / "dbt-bouncer"), "run", "--only", "manifest_checks"]
        env = {
            **os.environ,
            "DBT_PROJECT_DIR": str(scratch),
            "DBT_BOUNCER_CACHE_DIR": str(scratch / "cache"),
        }
        properties.write_text(
            yaml.safe_dump(changed, sort_keys=False), encoding="utf-8"
        )
        subprocess.run(parse, check=True, capture_output=True, text=True)
        results = scratch / "checks.json"
        failed = subprocess.run(
            [*bouncer, "--output-file", str(results), "--output-format", "json"],
            env=env,
        )
        if (
            failed.returncode != 1
            or not results.is_file()
            or "Oracle merge requires meta.publish.unique_key"
            not in results.read_text(encoding="utf-8")
        ):
            raise Exit("Expected dbt-bouncer to reject the missing Oracle merge key.")
        properties.write_text(original, encoding="utf-8")
        subprocess.run(parse, check=True, capture_output=True, text=True)
        subprocess.run(bouncer, env=env, check=True)


def run_step(action: str, conf: dict, timeout: int) -> None:
    if timeout <= 0:
        raise Exit("Supply a positive --timeout.")
    if PENDING.exists():
        pending = read_json(PENDING)
        pending_action = pending.get("action", pending.get("batch"))
        if pending_action != action:
            raise Exit(f"Resume the pending run for {pending_action} first.")
        previous_conf = pending.get("conf") or {"batch": pending["batch"]}
        if previous_conf.get("load_selection") != conf.get("load_selection"):
            raise Exit(
                f"Resume {action} with the original load IDs for {pending['run_id']}."
            )
        conf = previous_conf
    else:
        pending = {
            "action": action,
            "conf": conf,
            "run_id": f"activities-{action.removesuffix('.jsonl')}-{uuid4().hex}",
        }
    batch = conf.get("batch")
    if batch:
        release(batch)
    if not PENDING.exists():
        write_json(PENDING, pending)

    run_id = pending["run_id"]
    if dag_state(run_id) == "None":
        airflow(
            "dags", "trigger", DAG_ID, "--run-id", run_id, "--conf", json.dumps(conf)
        )
    outcome = wait_for_run(run_id, timeout)
    artifacts = sorted(
        path for path in (DBT_RUNS / run_id).glob("*/artifacts") if path.is_dir()
    )
    is_collision_step = batch == BATCHES[-1] and current_scene() == "initial"
    results = transform_results(artifacts) if is_collision_step else []
    expected_audit_failure = outcome == "failed" and guid_audit_failed(results)
    result_path = STATE / "runs" / f"{run_id}.json"
    result = {
        **pending,
        "batch": batch,
        "outcome": outcome,
        "dbt_artifacts": [str(path) for path in artifacts],
        "expected_audit_failure": expected_audit_failure,
    }
    write_json(result_path, result)
    PENDING.unlink()
    print(json.dumps(result, indent=2))
    if batch:
        print(
            f"Find this run's dlt load IDs in the Airflow ingest task log ({run_id})."
        )
    if expected_audit_failure:
        print(
            "Batch 3 failed the GUID uniqueness audit as expected. "
            "Its load is ready for replay."
        )
    elif is_collision_step and outcome == "success" and results:
        raise Exit(f"Batch 3 should fail the GUID audit. Check Airflow run {run_id}.")
    elif outcome == "failed":
        raise Exit(f"Check Airflow run {run_id} and its result at {result_path}.")
    if action.startswith("anomaly-"):
        case = action.removeprefix("anomaly-")
        from tooling.activities_demo.anomalies import CASES

        warnings = [
            row["unique_id"].split(".")[2]
            for row in transform_results(artifacts)
            if row["status"] == "warn"
        ]
        if CASES[case] not in warnings:
            raise Exit(f"Expected {CASES[case]} to warn. See {result_path}.")
        print(f"Elementary warned for {case}, and Oracle publication succeeded.")


def replay_conf(load_ids: list[str]) -> dict:
    import duckdb

    if not load_ids or not all(load_ids):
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
    missing = set(load_ids) - {load_id for (load_id,) in completed}
    if missing:
        raise Exit(f"No completed Activities loads for: {', '.join(sorted(missing))}.")
    return {
        "run_mode": "replay",
        "load_selection": {
            "activities": {
                "mode": "load_ids",
                "load_ids": list(dict.fromkeys(load_ids)),
            }
        },
    }


@task(help={"step": "Batch number from 0001 to 0003", "timeout": "Wait in seconds"})
def run(_context, step, timeout=120):
    """Release a numbered batch and wait for its Airflow run."""
    if step not in STEPS:
        raise Exit("Supply --step=0001, 0002 or 0003.")
    batch = f"batch-{step}.jsonl"
    check_deployment()
    with demo_lock():
        previous = {run["batch"] for run in demo_runs() if run["outcome"] == "success"}
        for prior in BATCHES[: STEPS.index(step)]:
            if prior not in previous:
                raise Exit(f"Run {prior} successfully first.")
        run_step(batch, {"batch": batch}, timeout)


@task(
    help={
        "load-ids": "Comma-separated dlt load IDs for Batches 1–3",
        "with-aggregate": "Publish the Python summary for both testing windows",
    }
)
def replay(_context, load_ids, timeout=120, with_aggregate=False):
    """Rebuild and publish the supplied loads using the corrected zone key."""
    check_deployment()
    with demo_lock():
        conf = replay_conf([load_id.strip() for load_id in load_ids.split(",")])
        if not PENDING.exists():
            require_idle()
            scene = current_scene()
            if scene == "initial":
                if not any(
                    record.get("batch") == BATCHES[-1]
                    and record.get("expected_audit_failure")
                    for record in demo_runs()
                ):
                    raise Exit(
                        "Confirm the GUID audit fails in step 0003 before replaying."
                    )
                archive = DATA_LAKE / "activities-before-key-fix.duckdb"
                if DATABASE.exists() and not archive.exists():
                    DATABASE.replace(archive)
                deploy_scene("key_repair")
            if with_aggregate:
                deploy_scene("python")
        run_step("replay-with-aggregate" if with_aggregate else "replay", conf, timeout)


@task(help={"load-id": "The completed dlt load ID for Batch 1"})
def replay_stale(_context, load_id, timeout=120):
    """Deploy the Fall filter change and replay just Batch 1."""
    check_deployment()
    with demo_lock():
        conf = replay_conf([load_id.strip()])
        if current_scene() == "initial":
            raise Exit("Run replay successfully before replay-stale.")
        if not PENDING.exists():
            require_idle()
            if current_scene() == "key_repair":
                if not any(
                    item.get("action") == "replay" and item["outcome"] == "success"
                    for item in demo_runs()
                ):
                    raise Exit("Run replay successfully before replay-stale.")
                deploy_scene("fall")
        run_step("replay-stale", conf, timeout)


@task(help={"case": "score, volume or mix"})
def anomaly(_context, case="score", timeout=180):
    """Land the anomaly history and Batch 4 through the regular Activities DAG."""
    from tooling.activities_demo.anomalies import CASES, clear_oracle_targets

    check_deployment()
    if case not in CASES:
        raise Exit(f"Choose an anomaly case from {', '.join(CASES)}.")
    if timeout <= 0:
        raise Exit("Supply a positive --timeout.")
    action = f"anomaly-{case}"
    with demo_lock():
        if not PENDING.exists():
            if WORKSPACE == PROJECT_ROOT or any(
                run.get("batch") for run in demo_runs()
            ):
                raise Exit(
                    "Use a separate Activities workspace for anomaly rehearsals."
                )
            require_idle()
            fixture = FIXTURES / "anomalies" / case / "batch-0004.jsonl"
            history = sorted((FIXTURES / "baseline").glob("day-*.jsonl"))
            if not fixture.is_file() or not history:
                raise Exit("Run prepare to generate the anomaly fixtures.")
            deploy_scene("monitoring")
            clear_oracle_targets()
            for directory in (SOURCE, LANDING, DLT_STATE):
                if directory.exists():
                    shutil.rmtree(directory)
            DATABASE.unlink(missing_ok=True)
            DATABASE.with_suffix(".duckdb.wal").unlink(missing_ok=True)
            SOURCE.mkdir(parents=True)
            for file in [*history, fixture]:
                shutil.copyfile(file, SOURCE / file.name)
        run_step(action, {}, timeout)
