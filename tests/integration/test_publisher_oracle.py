"""Opt-in tests: RUN_ORACLE_TESTS=1, using only UUID-named scratch tables."""

import json
import os
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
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
from support.inventory.generate import generate_batches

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

        def model(
            name,
            query,
            strategy="merge",
            *,
            key=None,
            updates=None,
            view=False,
            append_batch_id=None,
        ):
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
            if append_batch_id is not None:
                options["append_batch_id"] = append_batch_id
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


@pytest.fixture
def append_receipts(workspace, monkeypatch):
    migration = (
        PROJECT_ROOT / "oracle/migrations/007_create_publication_append_receipts.sql"
    ).read_text()
    definitions = migration.split(
        "CREATE TABLE reporting.publication_append_receipts (", 1
    )[1].split(");", 1)[0]
    name = workspace.target("receipts", definitions)
    monkeypatch.setattr(reporting, "_APPEND_RECEIPT_TABLE", name)
    return name


def test_append_receipts_roll_back_with_data_and_are_scoped_to_the_target(
    workspace, append_receipts
):
    w = workspace
    first = w.target("a_batch", "id NUMBER, label VARCHAR2(100)")
    second = w.target("b_batch", "id NUMBER CHECK (id > 0), label VARCHAR2(100)")
    w.model(first, "SELECT 1 AS id, 'first' AS label", "append", append_batch_id="a-1")
    w.model(
        second, "SELECT 0 AS id, 'second' AS label", "append", append_batch_id="a-1"
    )
    with pytest.raises(oracledb.IntegrityError, match="ORA-02290"):
        w.publish()
    assert w.rows(first) == w.rows(second) == []
    assert w.rows(append_receipts, "target_name, batch_id") == []

    w.model(
        second, "SELECT 2 AS id, 'second' AS label", "append", append_batch_id="a-1"
    )
    assert w.publish() == {first: 1, second: 1}
    assert w.publish() == {first: 0, second: 0}
    assert w.rows(append_receipts, "target_name, batch_id") == [
        (first, "a-1"),
        (second, "a-1"),
    ]

    w.model(first, "SELECT 3 AS id, 'later' AS label", "append", append_batch_id="a-2")
    assert w.publish() == {first: 1, second: 0}
    assert w.rows(first) == [(1, "first"), (3, "later")]


@pytest.mark.parametrize(
    "strategy, batch_id",
    [("replace", None), ("merge", None), ("append", None), ("append", "a-1")],
)
def test_lost_commit_acknowledgment_does_not_imply_rollback(
    workspace, monkeypatch, request, strategy, batch_id
):
    w = workspace
    if batch_id is not None:
        request.getfixturevalue("append_receipts")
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
        append_batch_id=batch_id,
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
    assert w.publish() == {name: 0 if batch_id else 1}
    assert len(w.rows(name)) == (2 if strategy == "append" and batch_id is None else 1)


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


@pytest.mark.parametrize("append_batch_id", [None, "fixture-output-1"])
def test_fixture_dlt_to_dbt_view_to_oracle(
    workspace, tmp_path, monkeypatch, request, append_batch_id
):
    w = workspace
    if append_batch_id is not None:
        request.getfixturevalue("append_receipts")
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
                    "append_batch_id": append_batch_id,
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

    def publish():
        return reporting.publish_reporting(
            w.database,
            manifest_path=project / "target/manifest.json",
            run_results_path=project / "target/run_results.json",
        )

    if append_batch_id:
        with ThreadPoolExecutor(max_workers=2) as executor:
            first = executor.submit(publish)
            second = executor.submit(publish)
            assert sorted([first.result()[name], second.result()[name]]) == [0, 5]
    else:
        assert publish() == publish() == {name: 5}
    assert w.rows(name) == [(i, f"event-{i}") for i in range(1, 6)]


def test_inventory_batch_merge_replay_and_reseed(
    workspace, tmp_path, monkeypatch, installed_dbt_project
):
    w = workspace
    migration = (
        PROJECT_ROOT / "oracle/migrations/005_create_inventory_current_stock.sql"
    )
    definitions = (
        migration.read_text()
        .split("CREATE TABLE reporting.rpt_inventory_current_stock (", 1)[1]
        .split(");", 1)[0]
    )
    name = w.target("inventory", definitions)
    watermark_migration = (
        PROJECT_ROOT / "oracle/migrations/006_create_publication_watermarks.sql"
    )
    checkpoint_definitions = (
        watermark_migration.read_text()
        .split("CREATE TABLE reporting.publication_watermarks (", 1)[1]
        .split(");", 1)[0]
    )
    checkpoints = w.target("watermarks", checkpoint_definitions)
    monkeypatch.setattr(reporting, "_WATERMARK_TABLE", checkpoints)
    project = installed_dbt_project(Path("airflow/dags/support/inventory/dbt"))
    properties = project / "models/reporting/_reporting__models.yml"
    properties.write_text(
        properties.read_text().replace(
            "materialized: incremental",
            f"materialized: incremental\n      alias: {name}",
        )
    )
    source = tmp_path / "inventory_source_data"
    landing = tmp_path / "landing"
    monkeypatch.setenv("INVENTORY_SOURCE_DATA_DIR", str(source))

    def ingest():
        return ingestion.run_ingest(
            ingest_callable="support.inventory.ingest:run_ingest",
            landing_url=str(landing),
            pipelines_dir=tmp_path / "dlt",
            dataset_name="inventory",
        )["load_ids"]

    def build(database, selection, *flags):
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
                "--selector",
                "inventory_reporting",
                "--vars",
                json.dumps({"load_selection": {"inventory": selection}}),
                *flags,
            ],
            env={
                **os.environ,
                "DUCKDB_PATH": str(database),
                "DLT_LANDING_PATH": str(landing / "inventory"),
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            },
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr

    def publish(database=w.database, *, reset=False):
        return reporting.publish_reporting(
            database,
            manifest_path=project / "target/manifest.json",
            run_results_path=project / "target/run_results.json",
            reset_watermarks=reset,
        )

    def stock():
        return w.rows(
            name,
            "dbms_lob.substr(sku, 16), quantity_on_hand, "
            "dbms_lob.substr(last_event_id, 16), sys_extract_utc(occurred_at)",
        )

    generate_batches(source, 1)
    first_loads = ingest()
    build(w.database, {"mode": "load_ids", "load_ids": first_loads})
    with duckdb.connect(str(w.database), read_only=True) as connection:
        [(first_stamp,)] = connection.execute(
            f"SELECT DISTINCT _last_updated_at FROM reporting.{name}"
        ).fetchall()
    assert publish() == {name: 2}
    assert publish() == {name: 0}
    assert w.rows(checkpoints, "published_through") == [(first_stamp,)]
    first_stock = stock()
    assert [row[:3] for row in first_stock] == [
        ("A", 10, "event-001"),
        ("B", 5, "event-002"),
    ]

    generate_batches(source, 2)
    build(w.database, {"mode": "load_ids", "load_ids": ingest()})
    constraint = f"{name}_qty"
    w.cursor.execute(
        f"ALTER TABLE {name} ADD CONSTRAINT {constraint} CHECK (quantity_on_hand <> 7)"
    )
    with pytest.raises(oracledb.IntegrityError, match="ORA-02290"):
        publish()
    assert stock() == first_stock
    assert w.rows(checkpoints, "published_through") == [(first_stamp,)]
    w.cursor.execute(f"ALTER TABLE {name} DROP CONSTRAINT {constraint}")

    generate_batches(source, 3)
    build(w.database, {"mode": "load_ids", "load_ids": ingest()})
    assert ingest() == []

    # A later build changes D. The publisher must recover A and C from batch 2
    # as well as D, even though only D has the newest update timestamp.
    new_event = {
        **json.loads((source / "batch-0002.jsonl").read_text().splitlines()[0]),
        "sku": "D",
        "event_id": "event-006",
        "source_batch": 4,
    }
    (source / "batch-0004.jsonl").write_text(json.dumps(new_event) + "\n")
    build(w.database, {"mode": "load_ids", "load_ids": ingest()})
    assert publish() == {name: 3}
    assert publish() == {name: 0}
    with duckdb.connect(str(w.database), read_only=True) as connection:
        [(latest_stamp,)] = connection.execute(
            f"SELECT max(_last_updated_at) FROM reporting.{name}"
        ).fetchall()
    assert latest_stamp > first_stamp
    assert w.rows(checkpoints, "published_through") == [(latest_stamp,)]
    current = stock()
    assert [row[:3] for row in current] == [
        ("A", 12, "event-003"),
        ("B", 5, "event-002"),
        ("C", 7, "event-004"),
        ("D", 12, "event-006"),
    ]
    assert current[1] == first_stock[1]
    assert current[0][3] == datetime(2026, 11, 16, 12)

    build(w.database, {"mode": "load_ids", "load_ids": first_loads})
    assert publish() == {name: 0}
    assert stock() == current

    rebuilt = tmp_path / "rebuilt.duckdb"
    build(rebuilt, {"mode": "all"}, "--full-refresh")
    with duckdb.connect(str(rebuilt)) as connection:
        connection.execute(
            f"UPDATE reporting.{name} SET _last_updated_at = ?", [first_stamp]
        )
    w.cursor.execute(f"DELETE FROM {name}")
    w.connection.commit()
    assert publish(rebuilt) == {name: 0}
    assert publish(rebuilt, reset=True) == {name: 4}
    assert stock() == current
    assert publish(rebuilt) == {name: 0}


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
