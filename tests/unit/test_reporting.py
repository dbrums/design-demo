import json
from contextlib import nullcontext
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
import oracledb
import pytest
from support.common import reporting

from reporting_ddl import (
    ReportingColumn,
    ReportingTable,
    generate_oracle_ddl,
    inspect_reporting_tables,
)


class FakeOracleCursor:
    def __init__(
        self,
        columns: dict[str, set[str]],
        *,
        fail_inserts: bool = False,
    ) -> None:
        self.columns = columns
        self.fail_inserts = fail_inserts
        self.rows = {name.lower(): [] for name in columns}
        self.description = []
        self.rowcount = 0
        self.statements: list[str] = []
        self.batch_sizes: list[int] = []
        self.bind_sizes = ()

    def execute(self, sql: str, **parameters: Any) -> None:
        normalized = " ".join(sql.split())
        self.statements.append(normalized)
        if normalized.endswith("WHERE 1 = 0"):
            projection, relation = normalized.removeprefix("SELECT ").split(" FROM ")
            name = relation.split()[0].upper()
            if name not in self.columns:
                raise oracledb.DatabaseError("ORA-00942: table or view does not exist")
            columns = projection.split(", ")
            if set(columns) - self.columns[name]:
                raise oracledb.DatabaseError("ORA-00904: invalid identifier")
            self.description = [
                SimpleNamespace(
                    type_code=oracledb.DB_TYPE_NUMBER
                    if column == "id"
                    else oracledb.DB_TYPE_CLOB
                )
                for column in columns
            ]
        elif normalized.startswith("DELETE FROM"):
            name = normalized.split()[2]
            self.rows[name] = []
        else:
            raise AssertionError(f"Unexpected Oracle SQL: {sql}")

    def executemany(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        if self.fail_inserts:
            raise RuntimeError("simulated Oracle failure")
        name = sql.split()[2]
        self.rows[name].extend(rows)
        self.rowcount = len(rows)
        self.batch_sizes.append(len(rows))

    def setinputsizes(self, *args: Any) -> None:
        self.bind_sizes = args


class FakeOracleConnection:
    def __init__(self, cursor: FakeOracleCursor) -> None:
        self._cursor = cursor
        self.commits = 0
        self.rollbacks = 0

    def cursor(self) -> FakeOracleCursor:
        return self._cursor

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1


def _reporting_database(path: Path) -> None:
    with duckdb.connect(str(path)) as connection:
        connection.execute("CREATE SCHEMA reporting")
        connection.execute(
            "CREATE TABLE reporting.summary AS SELECT 1 AS id, 'value' AS label"
        )


def _dbt_artifacts(
    path: Path,
    *,
    status: str = "success",
    publish_enabled: bool = True,
    strategy: object = "replace",
    **publish_options: Any,
) -> tuple[Path, Path]:
    artifact_path = path / "artifacts"
    artifact_path.mkdir()
    unique_id = "model.test_project.summary"
    manifest = {
        "nodes": {
            unique_id: {
                "resource_type": "model",
                "schema": "reporting",
                "alias": "summary",
                "config": {
                    "meta": {
                        "publish": {
                            "enabled": publish_enabled,
                            "destination": "oracle",
                            "strategy": strategy,
                            **publish_options,
                        }
                    }
                },
            }
        }
    }
    run_results = {"results": [{"unique_id": unique_id, "status": status}]}
    manifest_path = artifact_path / "manifest.json"
    run_results_path = artifact_path / "run_results.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    run_results_path.write_text(json.dumps(run_results), encoding="utf-8")
    return manifest_path, run_results_path


def _patch_oracle(
    monkeypatch: pytest.MonkeyPatch, connection: FakeOracleConnection
) -> None:
    monkeypatch.setattr(
        reporting.OracleSettings,
        "from_env",
        classmethod(lambda cls: object()),
    )
    monkeypatch.setattr(
        reporting,
        "oracle_connection",
        lambda *_: nullcontext(connection),
    )


def test_publish_uses_configured_row_limit(tmp_path, monkeypatch) -> None:
    database = tmp_path / "pipeline.duckdb"
    _reporting_database(database)
    with duckdb.connect(str(database)) as source:
        source.execute(
            "INSERT INTO reporting.summary SELECT i, 'row' FROM range(2, 5) r(i)"
        )
    manifest, results = _dbt_artifacts(tmp_path)
    cursor = FakeOracleCursor({"SUMMARY": {"id", "label"}})
    _patch_oracle(monkeypatch, FakeOracleConnection(cursor))
    monkeypatch.setenv("ORACLE_REPORTING_BATCH_ROWS", "2")

    counts = reporting.publish_reporting(
        database, manifest_path=manifest, run_results_path=results
    )

    assert counts == {"summary": 4}
    assert cursor.batch_sizes == [2, 2]


def test_reporting_tables_are_inspected_from_duckdb(tmp_path: Path) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)

    with duckdb.connect(str(database_path), read_only=True) as connection:
        tables = inspect_reporting_tables(connection)

    assert tables == (
        ReportingTable(
            name="summary",
            columns=(
                ReportingColumn("id", "INTEGER"),
                ReportingColumn("label", "VARCHAR"),
            ),
        ),
    )


def test_ddl_generator_emits_create_statements(tmp_path: Path) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)

    ddl = generate_oracle_ddl(database_path)

    assert ddl == ("CREATE TABLE summary (\n    id NUMBER(38),\n    label CLOB\n);\n")


def test_ddl_generator_uses_19c_json_storage(tmp_path: Path) -> None:
    database = tmp_path / "json.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE SCHEMA reporting")
        connection.execute("CREATE TABLE reporting.details (payload JSON)")
    assert "payload CLOB CHECK (payload IS JSON)" in generate_oracle_ddl(database)


def test_publisher_preserves_json_text_without_double_encoding(tmp_path, monkeypatch):
    database = tmp_path / "json.duckdb"
    documents = [
        {"nested": [{"text": "é", "flag": True}], "missing": None},
        [],
        {},
    ]
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE SCHEMA reporting")
        connection.execute(
            'CREATE TABLE reporting.summary (id INTEGER, "references" JSON)'
        )
        connection.executemany(
            "INSERT INTO reporting.summary VALUES (?, ?)",
            [(i, json.dumps(value)) for i, value in enumerate(documents)],
        )
        connection.execute("INSERT INTO reporting.summary VALUES (99, NULL)")
    manifest, results = _dbt_artifacts(tmp_path)
    cursor = FakeOracleCursor({"SUMMARY": {"id", "references"}})
    target = FakeOracleConnection(cursor)
    _patch_oracle(monkeypatch, target)
    reporting.publish_reporting(
        database, manifest_path=manifest, run_results_path=results
    )
    assert cursor.rows["summary"] == [
        *((i, json.dumps(value)) for i, value in enumerate(documents)),
        (99, None),
    ]
    assert cursor.bind_sizes == (oracledb.DB_TYPE_NUMBER, oracledb.DB_TYPE_CLOB)


def test_duckdb_varchar_lengths_are_not_available_for_oracle_ddl(tmp_path):
    database = tmp_path / "varchar.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE SCHEMA reporting")
        connection.execute("CREATE TABLE reporting.strings (label VARCHAR(10))")
        # DuckDB neither retains nor enforces the declared length.
        connection.execute("INSERT INTO reporting.strings VALUES (?)", ["x" * 5000])
        assert (
            inspect_reporting_tables(connection)[0].columns[0].duckdb_type == "VARCHAR"
        )
    assert "label CLOB" in generate_oracle_ddl(database)


def test_publish_reporting_commits_once(tmp_path: Path, monkeypatch) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)
    manifest_path, run_results_path = _dbt_artifacts(tmp_path)
    cursor = FakeOracleCursor({"SUMMARY": {"id", "label"}})
    target = FakeOracleConnection(cursor)
    _patch_oracle(monkeypatch, target)

    result = reporting.publish_reporting(
        database_path,
        manifest_path=manifest_path,
        run_results_path=run_results_path,
    )

    assert result == {"summary": 1}
    assert cursor.rows["summary"] == [(1, "value")]
    assert target.commits == 1
    assert target.rollbacks == 0


def test_publish_reporting_rolls_back_on_failure(tmp_path: Path, monkeypatch) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)
    manifest_path, run_results_path = _dbt_artifacts(tmp_path)
    cursor = FakeOracleCursor(
        {"SUMMARY": {"id", "label"}},
        fail_inserts=True,
    )
    target = FakeOracleConnection(cursor)
    _patch_oracle(monkeypatch, target)

    with pytest.raises(RuntimeError, match="simulated Oracle failure"):
        reporting.publish_reporting(
            database_path,
            manifest_path=manifest_path,
            run_results_path=run_results_path,
        )

    assert target.commits == 0
    assert target.rollbacks == 1


def test_publish_reporting_rejects_missing_oracle_table(
    tmp_path: Path, monkeypatch
) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)
    manifest_path, run_results_path = _dbt_artifacts(tmp_path)
    target = FakeOracleConnection(FakeOracleCursor({}))
    _patch_oracle(monkeypatch, target)

    with pytest.raises(oracledb.DatabaseError, match="ORA-00942"):
        reporting.publish_reporting(
            database_path,
            manifest_path=manifest_path,
            run_results_path=run_results_path,
        )

    assert target.commits == 0
    assert target.rollbacks == 0


def test_publish_reporting_requires_successful_dbt_result(tmp_path: Path) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)
    manifest_path, run_results_path = _dbt_artifacts(tmp_path, status="error")

    with pytest.raises(RuntimeError, match="was not successful"):
        reporting.publish_reporting(
            database_path,
            manifest_path=manifest_path,
            run_results_path=run_results_path,
        )


def test_publish_reporting_rejects_failed_data_tests(tmp_path):
    manifest, results = _dbt_artifacts(tmp_path)
    payload = json.loads(results.read_text())
    payload["results"].append({"unique_id": "test.fixture.unique_id", "status": "fail"})
    results.write_text(json.dumps(payload))
    with pytest.raises(RuntimeError, match=r"dbt build did not succeed: test.fixture"):
        reporting._published_models(manifest, results)


def test_publish_reporting_requires_explicitly_enabled_models(tmp_path: Path) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)
    manifest_path, run_results_path = _dbt_artifacts(tmp_path, publish_enabled=False)

    with pytest.raises(RuntimeError, match="no models enabled"):
        reporting.publish_reporting(
            database_path,
            manifest_path=manifest_path,
            run_results_path=run_results_path,
        )


@pytest.mark.parametrize("unmarked_name", ["internal", '"unrelated table"'])
def test_publish_reporting_ignores_unmarked_reporting_tables(
    tmp_path: Path, monkeypatch, unmarked_name
) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)
    with duckdb.connect(str(database_path)) as connection:
        connection.execute(f"CREATE TABLE reporting.{unmarked_name} AS SELECT 2 AS id")
    manifest_path, run_results_path = _dbt_artifacts(tmp_path)
    cursor = FakeOracleCursor({"SUMMARY": {"id", "label"}})
    target = FakeOracleConnection(cursor)
    _patch_oracle(monkeypatch, target)

    result = reporting.publish_reporting(
        database_path,
        manifest_path=manifest_path,
        run_results_path=run_results_path,
    )

    assert result == {"summary": 1}


@pytest.mark.parametrize("strategy", ["replace", "append"])
def test_publish_empty_and_repeated_inputs(tmp_path, monkeypatch, strategy):
    database = tmp_path / "pipeline.duckdb"
    _reporting_database(database)
    manifest, results = _dbt_artifacts(tmp_path, strategy=strategy)
    cursor = FakeOracleCursor({"SUMMARY": {"id", "label"}})
    target = FakeOracleConnection(cursor)
    _patch_oracle(monkeypatch, target)
    for _ in range(2):
        assert reporting.publish_reporting(
            database, manifest_path=manifest, run_results_path=results
        ) == {"summary": 1}
    assert len(cursor.rows["summary"]) == (1 if strategy == "replace" else 2)
    with duckdb.connect(str(database)) as source:
        source.execute("DELETE FROM reporting.summary")
    assert reporting.publish_reporting(
        database, manifest_path=manifest, run_results_path=results
    ) == {"summary": 0}
    assert len(cursor.rows["summary"]) == (0 if strategy == "replace" else 2)
    assert not any("count(*)" in sql for sql in cursor.statements)
    if strategy == "append":
        assert not any(sql.startswith("DELETE") for sql in cursor.statements)


@pytest.mark.parametrize(
    "strategy,options,error",
    [
        ("upsert", {}, "unknown publication strategy"),
        (["merge"], {}, r"model\.test_project\.summary: unknown publication strategy"),
        ("merge", {}, "requires unique_key"),
        ("merge", {"unique_key": "id"}, "list of columns"),
        ("merge", {"unique_key": ["id", "id"]}, "duplicate columns"),
        ("merge", {"unique_key": ["id;drop"]}, "unsafe"),
        ("merge", {"unique_key": ["id"], "update_columns": ["id"]}, "cannot update"),
        ("merge", {"unique_key": ["id"], "staging_table": "stage"}, "unknown settings"),
        ("append", {"unique_key": ["id"]}, "require merge"),
        ("append", {"use_watermark": True}, "require merge"),
        ("replace", {"append_batch_id": "batch-1"}, "requires append"),
        ("append", {"append_batch_id": " "}, "non-blank string"),
        ("append", {"append_batch_id": "x" * 257}, "up to 256 characters"),
        (
            "merge",
            {"unique_key": ["id"], "use_watermark": "true"},
            "must be a boolean",
        ),
    ],
)
def test_invalid_publication_metadata(tmp_path, strategy, options, error):
    manifest, results = _dbt_artifacts(tmp_path, strategy=strategy, **options)
    with pytest.raises((ValueError, RuntimeError), match=error):
        reporting._published_models(manifest, results)


@pytest.mark.parametrize("updates", [None, [], ["label"]])
def test_merge_sql_uses_one_bound_source_with_optional_updates(updates):
    model = reporting.PublishedModel(
        "model.fixture.summary",
        "reporting",
        "summary",
        "merge",
        ("id",),
        None if updates is None else tuple(updates),
    )
    sql = reporting._merge_sql(model, ("id", "label"))
    assert "USING (SELECT :1 AS id, :2 AS label FROM dual)" in sql
    assert "ON (t.id = s.id)" in sql
    assert "INSERT (id, label) VALUES (s.id, s.label)" in sql
    assert ("UPDATE SET t.label = s.label" in sql) is (updates != [])
    if updates != []:
        assert "t.id =" not in sql.split("UPDATE SET")[-1]


def test_readable_view_can_be_published_without_changing_ddl_defaults(
    tmp_path, monkeypatch
):
    database = tmp_path / "views.duckdb"
    with duckdb.connect(str(database)) as source:
        source.execute("CREATE SCHEMA reporting")
        source.execute(
            "CREATE VIEW reporting.summary AS SELECT 1 AS id, 'view' AS label"
        )
        assert inspect_reporting_tables(source) == ()
    manifest, results = _dbt_artifacts(tmp_path)
    cursor = FakeOracleCursor({"SUMMARY": {"id", "label"}})
    _patch_oracle(monkeypatch, FakeOracleConnection(cursor))
    assert reporting.publish_reporting(
        database, manifest_path=manifest, run_results_path=results
    ) == {"summary": 1}
    assert cursor.rows["summary"] == [(1, "view")]


def test_published_models_cannot_share_an_oracle_target(tmp_path):
    manifest_path, results_path = _dbt_artifacts(tmp_path)
    manifest = json.loads(manifest_path.read_text())
    duplicate = deepcopy(manifest["nodes"]["model.test_project.summary"])
    duplicate["schema"] = "other_schema"
    manifest["nodes"]["model.other_project.summary"] = duplicate
    manifest_path.write_text(json.dumps(manifest))
    results = json.loads(results_path.read_text())
    results["results"].append(
        {"unique_id": "model.other_project.summary", "status": "success"}
    )
    results_path.write_text(json.dumps(results))
    with pytest.raises(ValueError, match="distinct Oracle target names"):
        reporting._published_models(manifest_path, results_path)


def test_rollback_error_does_not_hide_the_original_publication_failure(
    tmp_path, monkeypatch
):
    database = tmp_path / "pipeline.duckdb"
    _reporting_database(database)
    manifest, results = _dbt_artifacts(tmp_path)
    target = FakeOracleConnection(
        FakeOracleCursor({"SUMMARY": {"id", "label"}}, fail_inserts=True)
    )
    _patch_oracle(monkeypatch, target)

    def rollback():
        raise ConnectionError("connection already lost")

    monkeypatch.setattr(target, "rollback", rollback)
    with pytest.raises(RuntimeError, match="simulated Oracle failure"):
        reporting.publish_reporting(
            database, manifest_path=manifest, run_results_path=results
        )


def test_target_description_preserves_column_order_and_native_bind_types():
    cursor = FakeOracleCursor({"SUMMARY": {"id", "label"}})
    assert reporting._target_types(cursor, "summary", ("label", "id")) == (
        oracledb.DB_TYPE_CLOB,
        oracledb.DB_TYPE_NUMBER,
    )
    assert cursor.statements == ["SELECT label, id FROM summary WHERE 1 = 0"]


@pytest.mark.parametrize("size", ["0", "-1"])
def test_publish_rejects_invalid_batch_limit_before_oracle_sql(
    tmp_path, monkeypatch, size
):
    database = tmp_path / "pipeline.duckdb"
    _reporting_database(database)
    manifest, results = _dbt_artifacts(tmp_path)
    cursor = FakeOracleCursor({"SUMMARY": {"id", "label"}})
    _patch_oracle(monkeypatch, FakeOracleConnection(cursor))
    monkeypatch.setenv("ORACLE_REPORTING_BATCH_ROWS", size)

    with pytest.raises(ValueError, match="greater than zero"):
        reporting.publish_reporting(
            database, manifest_path=manifest, run_results_path=results
        )
    assert cursor.statements == []


def test_missing_artifacts_raise_native_file_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        reporting._published_models(
            tmp_path / "missing.json", tmp_path / "results.json"
        )


def test_malformed_artifacts_raise_native_json_error(tmp_path):
    artifact = tmp_path / "malformed.json"
    artifact.write_text("not json")
    with pytest.raises(json.JSONDecodeError):
        reporting._published_models(artifact, tmp_path / "results.json")
