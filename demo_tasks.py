"""Run the learning activities demo from the repository root with Invoke."""

import json
import os
import shutil
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from fcntl import LOCK_EX, flock
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4

from invoke import task
from invoke.exceptions import Exit

from tooling.activities_demo.fixtures import prepare_fixtures, write_fixture

PROJECT_ROOT = Path(__file__).resolve().parent
WORKSPACE = Path(os.environ.get("ACTIVITIES_WORKSPACE", PROJECT_ROOT)).resolve()
DEMO = WORKSPACE / "data_lake/demo/activities"
FIXTURES = DEMO / "fixtures"
STATE = DEMO / "state"
SOURCE = WORKSPACE / "activities_source_data"
LANDING = WORKSPACE / "data_lake/landing/activities"
PENDING = STATE / "pending.json"
DAG_ID = "activities_ingest"
STEPS = ("0001", "0002", "0003")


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


def require_prior_batches(step: str) -> None:
    completed = set()
    for path in (STATE / "receipts").glob("*.json"):
        record = read_json(path)
        if record["load_ids"]:
            completed.add(record["batch"])
    for prior in STEPS[: STEPS.index(step)]:
        batch = f"batch-{prior}.jsonl"
        if batch not in completed:
            raise Exit(f"Land {batch} before running step {step}.")


@task
def prepare(_context):
    """Prepare the fixed JSONL batches, profiling sample and anomaly fixtures."""
    with demo_lock():
        try:
            prepare_fixtures(FIXTURES)
        except ValueError as exc:
            raise Exit(str(exc)) from exc
    print(f"Fixtures ready at {FIXTURES}")


@task
def reset(_context):
    """Clear the activities source, landing and run state for a fresh rehearsal."""
    with demo_lock():
        if PENDING.exists():
            run_id = read_json(PENDING)["run_id"]
            if dag_state(run_id) in ("queued", "running"):
                raise Exit(f"Airflow run {run_id} is still active.")
        for directory in (SOURCE, LANDING, STATE):
            if directory.exists():
                shutil.rmtree(directory)
    print(f"Activities working state cleared. Fixtures are at {FIXTURES}")


@task(help={"step": "Batch number from 0001 to 0003", "timeout": "Wait in seconds"})
def run(_context, step, timeout=120):
    """Release a numbered batch, wait for its Airflow run and record the result."""
    if step not in STEPS or timeout <= 0:
        raise Exit("Supply --step=0001, 0002 or 0003 and a positive --timeout.")
    batch = f"batch-{step}.jsonl"
    with demo_lock():
        if PENDING.exists():
            pending = read_json(PENDING)
            if pending["batch"] != batch:
                raise Exit(f"Resume the pending run for {pending['batch']} first.")
        else:
            require_prior_batches(step)
            pending = {"batch": batch, "run_id": f"activities-{step}-{uuid4().hex}"}
        release(batch)
        write_json(PENDING, pending)

        run_id = pending["run_id"]
        if dag_state(run_id) == "None":
            airflow(
                "dags",
                "trigger",
                DAG_ID,
                "--run-id",
                run_id,
                "--conf",
                json.dumps({"batch": batch}),
            )
        outcome = wait_for_run(run_id, timeout)
        receipt_path = STATE / "receipts" / f"{run_id}.json"
        receipt = read_json(receipt_path) if receipt_path.is_file() else {}
        artifacts = sorted((STATE / "dbt" / run_id).glob("*/artifacts"))
        result_path = STATE / "runs" / f"{run_id}.json"
        result = {
            **pending,
            "outcome": outcome,
            "load_ids": receipt.get("load_ids", []),
            "landing_receipt": str(receipt_path) if receipt else None,
            "dbt_artifacts": [str(path) for path in artifacts if path.is_dir()],
        }
        write_json(result_path, result)
        PENDING.unlink()
    print(json.dumps(result, indent=2))
    if outcome == "failed" or not receipt:
        raise Exit(f"Check Airflow run {run_id} and its result at {result_path}.")
