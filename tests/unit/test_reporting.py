import json
from contextlib import nullcontext
from copy import deepcopy
from pathlib import Path
from typing import Any

import duckdb
import pytest
from support.common import reporting
from support.common.reporting import _reporting_batches

from reporting_ddl import (
    ReportingColumn,
    ReportingTable,
    generate_oracle_ddl,
    inspect_reporting_tables,
)


class FakeRows:
    def __init__(self, rows: list[tuple[str, ...]]) -> None:
        self.rows = rows
        self.offset = 0

    def fetchmany(self, size: int) -> list[tuple[str, ...]]:
        rows = self.rows[self.offset : self.offset + size]
        self.offset += len(rows)
        return rows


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
        self.result: list[tuple[Any, ...]] = []
        self.rowcount = 0
        self.statements: list[str] = []
        self.bind_sizes = ()

    def execute(self, sql: str, **parameters: Any) -> None:
        normalized = " ".join(sql.split())
        self.statements.append(normalized)
        if normalized.startswith("SELECT object_type FROM user_objects"):
            name = parameters["name"]
            self.result = [("TABLE",)] if name in self.columns else []
        elif normalized.startswith("SELECT lower(column_name)"):
            name = parameters["name"]
            self.result = [
                (column, "NUMBER" if column == "id" else "CLOB", 22, None, None)
                for column in sorted(self.columns[name])
            ]
        elif normalized.startswith("DELETE FROM"):
            name = normalized.split()[2]
            self.rows[name] = []
        elif normalized.startswith("SELECT count(*) FROM"):
            name = normalized.split()[3]
            self.result = [(len(self.rows[name]),)]
        else:
            raise AssertionError(f"Unexpected Oracle SQL: {sql}")

    def executemany(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        if self.fail_inserts:
            raise RuntimeError("simulated Oracle failure")
        name = sql.split()[2]
        self.rows[name].extend(rows)
        self.rowcount = len(rows)

    def setinputsizes(self, *args: Any) -> None:
        self.bind_sizes = args

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.result[0] if self.result else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.result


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
    strategy: str = "replace",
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


def test_reporting_batches_use_configured_row_limit(monkeypatch) -> None:
    monkeypatch.setenv("ORACLE_REPORTING_BATCH_ROWS", "2")
    source = FakeRows([("a",), ("b",), ("c",), ("d",)])

    batches = list(_reporting_batches(source))

    assert [len(batch) for batch in batches] == [2, 2]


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

    with pytest.raises(RuntimeError, match="make reporting-ddl"):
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


def test_publish_reporting_ignores_unmarked_reporting_tables(
    tmp_path: Path, monkeypatch
) -> None:
    database_path = tmp_path / "pipeline.duckdb"
    _reporting_database(database_path)
    with duckdb.connect(str(database_path)) as connection:
        connection.execute("CREATE TABLE reporting.internal AS SELECT 2 AS id")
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
    if strategy == "append":
        assert not any("count(*)" in sql for sql in cursor.statements)
        assert not any(sql.startswith("DELETE") for sql in cursor.statements)


@pytest.mark.parametrize(
    "strategy,options,error",
    [
        ("upsert", {}, "unknown publication strategy"),
        ("merge", {}, "requires unique_key"),
        ("merge", {"unique_key": "id"}, "list of columns"),
        ("merge", {"unique_key": ["id", "id"]}, "duplicate columns"),
        ("merge", {"unique_key": ["id;drop"]}, "unsafe"),
        ("merge", {"unique_key": ["id"], "update_columns": ["id"]}, "cannot update"),
        ("merge", {"unique_key": ["id"], "staging_table": "stage"}, "unknown settings"),
        ("append", {"unique_key": ["id"]}, "require merge"),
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
    table = ReportingTable(
        "summary",
        (
            ReportingColumn("id", "INTEGER"),
            ReportingColumn("label", "VARCHAR"),
        ),
    )
    sql = reporting._merge_sql(model, table)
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
