"""Opt-in tests: RUN_ORACLE_TESTS=1, using only UUID-named scratch tables."""

import json
import os
import shutil
import subprocess
import sys
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from uuid import uuid4

import dlt
import duckdb
import oracledb
import pytest
from support.common import ingestion, reporting
from support.common.oracle import OracleSettings, oracle_connection

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("RUN_ORACLE_TESTS") != "1",
        reason="Set RUN_ORACLE_TESTS=1 with local Oracle credentials",
    ),
]
PROJECT_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("strategy", ["replace", "append", "merge"])
def test_clob_json_roundtrip(workspace, strategy):
    w = workspace
    name = w.target(
        "json", "id NUMBER PRIMARY KEY, references CLOB CHECK (references IS JSON)"
    )
    document = {
        "items": [{"text": "é" * 10000, "enabled": True}],
        "empty": [],
        "null": None,
    }
    encoded = json.dumps(document, ensure_ascii=False).replace("'", "''")
    w.model(
        name,
        f"""SELECT 1 AS id, '{encoded}'::JSON AS "references"
        UNION ALL SELECT 2, '[]'::JSON
        UNION ALL SELECT 3, '{{}}'::JSON
        UNION ALL SELECT 4, NULL::JSON""",
        strategy,
        key=["id"] if strategy == "merge" else None,
    )
    assert w.publish() == {name: 4}
    assert [
        (
            key,
            json.loads(value.read()) if isinstance(value, oracledb.LOB) else value,
        )
        for key, value in w.rows(name, "id, references")
    ] == [
        (1, document),
        (2, []),
        (3, {}),
        (4, None),
    ]
    if strategy != "append":
        assert w.publish() == {name: 4}


@pytest.mark.parametrize("strategy", ["replace", "append", "merge"])
def test_json_constraint_rejects_invalid_text_and_rolls_back(workspace, strategy):
    w = workspace
    name = w.target(
        "invalid_json", "id NUMBER PRIMARY KEY, payload CLOB CHECK (payload IS JSON)"
    )
    w.cursor.execute(f"""INSERT INTO {name} VALUES (99, '{{"old":true}}')""")
    w.connection.commit()
    w.model(
        name,
        "SELECT 1 AS id, '{}' AS payload UNION ALL SELECT 2, 'not json'",
        strategy,
        key=["id"] if strategy == "merge" else None,
    )
    with pytest.raises(oracledb.IntegrityError, match="ORA-02290"):
        w.publish()
    rows = w.rows(name, "id, payload")
    assert len(rows) == 1
    assert rows[0][0] == 99
    value = rows[0][1]
    assert (json.loads(value.read()) if isinstance(value, oracledb.LOB) else value) == {
        "old": True
    }


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    settings = OracleSettings.from_env()
    if settings.host not in {"localhost", "127.0.0.1", "::1"}:
        pytest.fail(
            "Publisher tests require local Oracle; never point these at production"
        )
    prefix = f"pubt_{uuid4().hex[:10]}"
    created = []
    nodes = {}
    database = tmp_path / "pipeline.duckdb"
    with duckdb.connect(str(database)) as source:
        source.execute("CREATE SCHEMA reporting")

    with oracle_connection(settings) as connection:
        cursor = connection.cursor()

        def target(suffix, definitions):
            name = f"{prefix}_{suffix}"
            cursor.execute(f"CREATE TABLE {name} ({definitions})")
            created.append(name)
            return name

        def model(name, query, strategy="merge", *, key=None, updates=None, view=False):
            with duckdb.connect(str(database)) as source:
                source.execute(
                    f"CREATE OR REPLACE {'VIEW' if view else 'TABLE'} "
                    f"reporting.{name} AS {query}"
                )
            options = {"enabled": True, "destination": "oracle", "strategy": strategy}
            if key is not None:
                options["unique_key"] = key
            if updates is not None:
                options["update_columns"] = updates
            unique_id = f"model.publisher_fixture.{name}"
            nodes[unique_id] = {
                "resource_type": "model",
                "schema": "reporting",
                "alias": name,
                "config": {"meta": {"publish": options}},
            }

        def publish():
            manifest = tmp_path / "manifest.json"
            results = tmp_path / "run_results.json"
            manifest.write_text(json.dumps({"nodes": nodes}))
            results.write_text(
                json.dumps(
                    {
                        "results": [
                            {"unique_id": unique_id, "status": "success"}
                            for unique_id in nodes
                        ]
                    }
                )
            )
            return reporting.publish_reporting(
                database, manifest_path=manifest, run_results_path=results
            )

        def rows(name, columns="id, label"):
            cursor.execute(f"SELECT {columns} FROM {name} ORDER BY 1")
            return cursor.fetchall()

        monkeypatch.setenv("ORACLE_REPORTING_BATCH_ROWS", "2")
        try:
            yield SimpleNamespace(
                target=target,
                model=model,
                publish=publish,
                rows=rows,
                connection=connection,
                cursor=cursor,
                database=database,
            )
        finally:
            connection.rollback()
            for name in reversed(created):
                # Only names returned by this fixture's successful CREATEs are removed.
                cursor.execute(f"DROP TABLE {name} PURGE")


@pytest.mark.parametrize("updates", [None, [], ["label"]])
def test_merge_composite_keys_updates_defaults_clobs_and_repetition(workspace, updates):
    w = workspace
    name = w.target(
        "merge",
        "id NUMBER, region VARCHAR2(10), label CLOB, "
        "status VARCHAR2(20), extra VARCHAR2(20) DEFAULT 'default', "
        "PRIMARY KEY (id, region)",
    )
    w.cursor.executemany(
        f"INSERT INTO {name} (id, region, label, status) VALUES (:1,:2,:3,:4)",
        [
            (1, "us", "old", "old-status"),
            (9, "us", "keep", "keep-status"),
        ],
    )
    w.connection.commit()
    w.model(
        name,
        "SELECT i AS id, 'us' AS region, repeat('é', 40000) AS label, "
        "'new-status' AS status FROM range(1, 6) r(i)",
        key=["id", "region"],
        updates=updates,
        view=True,
    )
    assert w.publish() == {name: 5}
    assert w.publish() == {name: 5}
    rows = w.rows(name, "id, label, status, extra")
    assert [row[0] for row in rows] == [1, 2, 3, 4, 5, 9]
    expected_label = "old" if updates == [] else "é" * 40000
    assert rows[0][1].read() == expected_label
    assert rows[0][2] == ("new-status" if updates is None else "old-status")
    assert rows[1][1].read() == "é" * 40000
    assert rows[1][3] == "default"
    assert rows[-1][1].read() == "keep"


def test_merge_key_can_be_a_quoted_duckdb_keyword(workspace):
    w = workspace
    name = w.target("quoted_key", "references NUMBER PRIMARY KEY, label VARCHAR2(100)")
    w.model(name, """SELECT 1 AS "references", 'old' AS label""", key=["references"])
    assert w.publish() == {name: 1}
    w.model(name, """SELECT 1 AS "references", 'new' AS label""", key=["references"])
    assert w.publish() == {name: 1}
    assert w.rows(name, "references, label") == [(1, "new")]


@pytest.mark.parametrize("strategy", ["replace", "append", "merge"])
def test_empty_input_and_repetition(workspace, strategy):
    w = workspace
    name = w.target("empty", "id NUMBER PRIMARY KEY, label VARCHAR2(100)")
    w.cursor.execute(f"INSERT INTO {name} VALUES (99, 'existing')")
    w.connection.commit()
    key = ["id"] if strategy == "merge" else None
    w.model(name, "SELECT 1 AS id, 'new' AS label WHERE false", strategy, key=key)
    assert w.publish() == {name: 0}
    assert w.rows(name) == ([] if strategy == "replace" else [(99, "existing")])
    w.model(name, "SELECT 1 AS id, 'new' AS label", strategy, key=key)
    w.publish()
    if strategy == "append":
        with pytest.raises(oracledb.IntegrityError):
            w.publish()
    else:
        w.publish()
    assert w.rows(name)[0] == (1, "new")


@pytest.mark.parametrize(
    "query,error",
    [
        ("SELECT NULL::INTEGER AS id, 'null' AS label", "non-null"),
        ("SELECT 1 AS id, 'duplicate' AS label FROM range(4)", "duplicate incoming"),
    ],
)
def test_merge_rejects_bad_keys_before_any_target_write(workspace, query, error):
    w = workspace
    first = w.target("a_replace", "id NUMBER, label VARCHAR2(100)")
    merge = w.target("z_merge", "id NUMBER PRIMARY KEY, label VARCHAR2(100)")
    w.cursor.execute(f"INSERT INTO {first} VALUES (99, 'keep')")
    w.connection.commit()
    w.model(first, "SELECT 1 AS id, 'replace' AS label", "replace")
    w.model(merge, query, key=["id"])
    with pytest.raises(ValueError, match=error):
        w.publish()
    assert w.rows(first) == [(99, "keep")]
    assert w.rows(merge) == []


@pytest.mark.parametrize(
    "key_type,key_value",
    [
        ("VARCHAR2(20)", "''"),
        ("RAW(16)", "''::BLOB"),
    ],
)
def test_merge_rejects_oracle_empty_keys(workspace, key_type, key_value):
    w = workspace
    name = w.target("keytype", f"id {key_type} PRIMARY KEY, label VARCHAR2(100)")
    w.model(name, f"SELECT {key_value} AS id, 'value' AS label", key=["id"])
    with pytest.raises(ValueError, match="non-null"):
        w.publish()


@pytest.mark.parametrize("case", ["key", "update"])
def test_merge_rejects_unknown_columns(workspace, case):
    w = workspace
    name = w.target("config", "id NUMBER PRIMARY KEY, label VARCHAR2(100)")
    w.model(
        name,
        "SELECT 1 AS id, 'value' AS label",
        key=["missing"] if case == "key" else ["id"],
        updates=["missing"] if case == "update" else None,
    )
    with pytest.raises(ValueError, match="unknown merge columns"):
        w.publish()


@pytest.mark.parametrize(
    "key_type,expression",
    [
        ("DATE", "DATE '2026-11-15'"),
        ("RAW(16)", "'\\x01\\x02'::BLOB"),
        ("TIMESTAMP(6)", "TIMESTAMP '2026-11-15 12:34:56.123456'"),
        ("NUMBER(20,4)", "123456789.1234::DECIMAL(20,4)"),
        ("VARCHAR2(100)", "'unicode 日本語'"),
    ],
)
def test_deployed_scalar_merge_keys(workspace, key_type, expression):
    w = workspace
    name = w.target("scalar", f"id {key_type} PRIMARY KEY, label VARCHAR2(100)")
    w.model(name, f"SELECT {expression} AS id, 'value' AS label", key=["id"])
    assert w.publish() == w.publish() == {name: 1}


@pytest.mark.parametrize("missing", ["table", "column"])
def test_native_target_description_errors_precede_all_writes(workspace, missing):
    w = workspace
    first = w.target("a_replace", "id NUMBER, label VARCHAR2(100)")
    second = (
        w.target("z_missing", "id NUMBER")
        if missing == "column"
        else first + "_missing"
    )
    w.cursor.execute(f"INSERT INTO {first} VALUES (99, 'keep')")
    w.connection.commit()
    for name in [first, second]:
        w.model(name, "SELECT 1 AS id, 'new' AS label", "replace")
    with pytest.raises(
        oracledb.DatabaseError,
        match="ORA-00904" if missing == "column" else "ORA-00942",
    ):
        w.publish()
    assert w.rows(first) == [(99, "keep")]


@pytest.mark.parametrize("strategy", ["replace", "append", "merge"])
def test_zero_batch_limit_cannot_publish_empty_data(workspace, monkeypatch, strategy):
    w = workspace
    name = w.target("batch", "id NUMBER PRIMARY KEY, label VARCHAR2(100)")
    w.cursor.execute(f"INSERT INTO {name} VALUES (99, 'keep')")
    w.connection.commit()
    w.model(
        name,
        "SELECT 1 AS id, 'new' AS label",
        strategy,
        key=["id"] if strategy == "merge" else None,
    )
    monkeypatch.setenv("ORACLE_REPORTING_BATCH_ROWS", "0")
    with pytest.raises(ValueError, match="greater than zero"):
        w.publish()
    assert w.rows(name) == [(99, "keep")]


def test_mixed_strategy_failure_rolls_back_prior_models_and_batches(workspace):
    w = workspace
    replace = w.target("a_replace", "id NUMBER, label VARCHAR2(100)")
    merge = w.target("b_merge", "id NUMBER PRIMARY KEY, label VARCHAR2(100)")
    append = w.target("z_append", "id NUMBER PRIMARY KEY, label VARCHAR2(100)")
    for name in [replace, merge, append]:
        w.cursor.execute(f"INSERT INTO {name} VALUES (1, 'original')")
    w.connection.commit()
    query = "SELECT i AS id, 'changed' AS label FROM range(1, 6) r(i)"
    w.model(replace, query, "replace")
    w.model(merge, query, key=["id"])
    w.model(
        append,
        "SELECT 2 AS id, 'rolled back' AS label UNION ALL "
        "SELECT 1 AS id, 'collision' AS label",
        "append",
    )
    with pytest.raises(oracledb.IntegrityError):
        w.publish()
    for name in [replace, merge, append]:
        assert w.rows(name) == [(1, "original")]


@pytest.mark.parametrize("strategy", ["replace", "merge", "append"])
def test_lost_commit_acknowledgment_does_not_imply_rollback(
    workspace, monkeypatch, strategy
):
    w = workspace
    name = w.target(
        "ack",
        "id NUMBER, label VARCHAR2(100)"
        + (", PRIMARY KEY (id)" if strategy == "merge" else ""),
    )
    w.model(
        name,
        "SELECT 1 AS id, 'value' AS label",
        strategy,
        key=["id"] if strategy == "merge" else None,
    )
    real_connection = reporting.oracle_connection

    @contextmanager
    def lose_ack(settings):
        with real_connection(settings) as connection:

            def commit():
                connection.commit()
                raise ConnectionError("simulated lost commit acknowledgment")

            yield SimpleNamespace(
                cursor=connection.cursor, commit=commit, rollback=connection.rollback
            )

    with monkeypatch.context() as patch:
        patch.setattr(reporting, "oracle_connection", lose_ack)
        with pytest.raises(ConnectionError, match="lost commit"):
            w.publish()
    assert w.rows(name) == [(1, "value")]
    w.publish()
    assert len(w.rows(name)) == (2 if strategy == "append" else 1)


@pytest.mark.parametrize("strategy", ["replace", "append", "merge"])
def test_null_then_long_values_numbers_dates_and_binary_binds(workspace, strategy):
    w = workspace
    name = w.target(
        "types",
        "id NUMBER PRIMARY KEY, payload CLOB, amount NUMBER(20,4), "
        "day DATE, stamp TIMESTAMP(6), raw_data BLOB, national NVARCHAR2(100), "
        "national_payload NCLOB",
    )
    w.model(
        name,
        "SELECT i::INTEGER AS id, CASE WHEN i <= 2 THEN NULL ELSE "
        "repeat('long unicode ☃', 5000) END AS payload, "
        "CASE WHEN i <= 2 THEN NULL ELSE 123456789.1234::DECIMAL(20,4) END AS amount, "
        "CASE WHEN i <= 2 THEN NULL ELSE DATE '2026-11-15' END AS day, "
        "CASE WHEN i <= 2 THEN NULL ELSE "
        "TIMESTAMP '2026-11-15 12:34:56.123456' END AS stamp, "
        "CASE WHEN i <= 2 THEN NULL ELSE repeat('raw', 16000)::BLOB END AS raw_data, "
        "CASE WHEN i <= 2 THEN NULL ELSE '日本語' END AS national, "
        "CASE WHEN i <= 2 THEN NULL ELSE "
        "repeat('日本語', 20000) END AS national_payload "
        "FROM range(1,5) r(i)",
        strategy,
        key=["id"] if strategy == "merge" else None,
    )
    assert w.publish() == {name: 4}
    rows = w.rows(
        name, "id, payload, amount, day, stamp, raw_data, national, national_payload"
    )
    assert rows[0][1:] == (None,) * 7
    assert rows[-1][1].read() == "long unicode ☃" * 5000
    assert Decimal(str(rows[-1][2])) == Decimal("123456789.1234")
    assert rows[-1][3].date() == date(2026, 11, 15)
    assert rows[-1][4] == datetime(2026, 11, 15, 12, 34, 56, 123456)
    assert rows[-1][5].read() == b"raw" * 16000
    assert rows[-1][6] == "日本語"
    assert rows[-1][7].read() == "日本語" * 20000


def test_fixture_dlt_to_dbt_view_to_oracle(workspace, tmp_path, monkeypatch):
    w = workspace
    name = w.target("smoke", "id NUMBER PRIMARY KEY, label VARCHAR2(100)")

    def ingest(**kwargs):
        pipeline = dlt.pipeline(pipeline_name="publisher_smoke", **kwargs)
        return pipeline.run(
            dlt.resource(
                [{"id": i, "label": f"event-{i}"} for i in range(1, 6)],
                name="events",
                write_disposition="append",
            )
        )

    monkeypatch.setattr(ingestion, "_load_callable", lambda _: ingest)
    loaded = ingestion.run_ingest(
        ingest_callable="fixture:ingest",
        landing_url=str(tmp_path / "landing"),
        pipelines_dir=tmp_path / "dlt",
        dataset_name="fixture",
    )
    project = tmp_path / "dbt"
    shutil.copytree(PROJECT_ROOT / "tests/fixtures/publisher", project)
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "dbt.cli.main",
            "build",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(project),
            "--vars",
            json.dumps(
                {
                    "publication_table": name,
                    "load_ids": loaded["load_ids"],
                }
            ),
        ],
        env={
            **os.environ,
            "DUCKDB_PATH": str(w.database),
            "PUBLISHER_LANDING_PATH": str(tmp_path / "landing/fixture"),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert reporting.publish_reporting(
        w.database,
        manifest_path=project / "target/manifest.json",
        run_results_path=project / "target/run_results.json",
    ) == {name: 5}
    assert w.rows(name) == [(i, f"event-{i}") for i in range(1, 6)]


@pytest.mark.skipif(
    os.environ.get("RUN_PUBLISHER_BENCHMARKS") != "1",
    reason="Set RUN_PUBLISHER_BENCHMARKS=1 for the opt-in scale benchmark",
)
@pytest.mark.parametrize("width", [64, 8192])
@pytest.mark.parametrize("strategy", ["replace", "append", "merge"])
def test_publisher_benchmark(workspace, monkeypatch, strategy, width):
    w = workspace
    count = int(os.environ.get("PUBLISHER_BENCHMARK_ROWS", "10000"))
    batch = int(os.environ.get("PUBLISHER_BENCHMARK_BATCH_ROWS", "1000"))
    assert count > 0 and batch > 0
    monkeypatch.setenv("ORACLE_REPORTING_BATCH_ROWS", str(batch))
    name = w.target("bench", "id NUMBER PRIMARY KEY, label CLOB")
    query = (
        f"SELECT i AS id, repeat('x', {width}) AS label FROM range(1, {count + 1}) r(i)"
    )
    w.model(name, query, strategy, key=["id"] if strategy == "merge" else None)
    for phase in ["initial", "repeat"]:
        if phase == "repeat" and strategy == "append":
            # An append model must expose a new batch, not accumulated history.
            w.model(
                name,
                f"SELECT i + {count} AS id, repeat('x', {width}) AS label "
                f"FROM range(1, {count + 1}) r(i)",
                strategy,
            )
        started = monotonic()
        assert w.publish() == {name: count}
        elapsed = monotonic() - started
        print(
            json.dumps(
                {
                    "strategy": strategy,
                    "phase": phase,
                    "rows": count,
                    "payload_bytes": width,
                    "batch_rows": batch,
                    "seconds": round(elapsed, 3),
                    "rows_per_second": round(count / elapsed),
                    "driver": oracledb.__version__,
                    "oracle": w.connection.version,
                }
            )
        )
    w.cursor.execute(f"SELECT count(*) FROM {name}")
    assert w.cursor.fetchone()[0] == count * (2 if strategy == "append" else 1)
