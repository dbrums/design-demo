from pathlib import Path

import pytest
from dbt_bouncer.testing import check_fails, check_passes

CUSTOM_CHECKS = Path(__file__).resolve().parents[2] / "tooling/dbt_checks"
EVENTS = "source.example.raw.events"
LOADS = "source.example.raw._dlt_loads"
SELECTOR = "model.cyber_dbt.selected_loads"
PREDICATE = "macro.cyber_dbt.selected_load_predicate"
INVALID_PARENTS = "exactly one business source"
MISSING_PREDICATE = "must use cyber_dbt.selected_load_predicate"


@pytest.mark.parametrize(
    ("parents", "dlt", "macros", "failure"),
    [
        ([EVENTS], False, [], None),
        ([EVENTS, SELECTOR], True, [PREDICATE], None),
        ([EVENTS, LOADS, SELECTOR], True, [PREDICATE], None),
        ([EVENTS], True, [], MISSING_PREDICATE),
        ([EVENTS, SELECTOR], True, [], MISSING_PREDICATE),
        ([SELECTOR], False, [], INVALID_PARENTS),
        ([EVENTS, LOADS], True, [PREDICATE], MISSING_PREDICATE),
        ([EVENTS, "source.example.other._dlt_loads"], False, [], INVALID_PARENTS),
        ([EVENTS, "source.example.raw.other"], False, [], INVALID_PARENTS),
        ([EVENTS, "model.example.selected_loads"], False, [], INVALID_PARENTS),
        ([EVENTS, "seed.example.reference"], False, [], INVALID_PARENTS),
    ],
)
def test_staging_dependencies(parents, dlt, macros, failure):
    sources = {EVENTS: {}}
    if dlt:
        sources[LOADS] = {}
    kwargs = {
        "custom_checks_dir": CUSTOM_CHECKS,
        "model": {"depends_on": {"nodes": parents, "macros": macros}},
        "ctx_manifest_obj": {"sources": sources},
    }
    if failure:
        check_fails("check_staging_dependencies", match=failure, **kwargs)
    else:
        check_passes("check_staging_dependencies", **kwargs)


@pytest.mark.parametrize(
    ("columns", "merge_key", "failure"),
    [
        (["event_pk"], ["event_pk"], None),
        (["id"], None, "exactly one <entity>_pk column"),
        (["event_pk", "version_pk"], None, "exactly one <entity>_pk column"),
        (["event_pk", "version"], ["event_pk", "version"], "meta.publish.unique_key"),
    ],
)
def test_model_primary_key(columns, merge_key, failure):
    publish = {"enabled": True, "strategy": "merge", "unique_key": merge_key}
    kwargs = {
        "custom_checks_dir": CUSTOM_CHECKS,
        "model": {
            "columns": {name: {"data_type": "varchar"} for name in columns},
            "config": {"meta": {"publish": publish}},
        },
    }
    if failure:
        check_fails("check_model_primary_key", match=failure, **kwargs)
    else:
        check_passes("check_model_primary_key", **kwargs)


@pytest.mark.parametrize(
    "data_type", ["int8", "UHUGEINT", "BIGNUM", "VARCHAR(32)", "TEXT"]
)
def test_primary_key_accepts_integer_and_string_types(data_type):
    check_passes(
        "check_model_primary_key",
        custom_checks_dir=CUSTOM_CHECKS,
        model={"columns": {"entity_pk": {"data_type": data_type}}, "config": {}},
    )


@pytest.mark.parametrize(
    "data_type",
    [
        None,
        "date",
        "timestamp",
        "timestamp with time zone",
        "boolean",
        "decimal(9,0)",
        "uuid",
        "unknown_type",
    ],
)
def test_primary_key_requires_an_integer_or_string_type(data_type):
    check_fails(
        "check_model_primary_key",
        custom_checks_dir=CUSTOM_CHECKS,
        match="must declare an integer or string type",
        model={"columns": {"entity_pk": {"data_type": data_type}}},
    )


def test_oracle_merge_matches_dbt_incremental_key():
    model = {
        "columns": {"stock_pk": {"data_type": "varchar"}, "warehouse_id": {}},
        "config": {
            "materialized": "incremental",
            "unique_key": "stock_pk",
            "meta": {
                "publish": {
                    "enabled": True,
                    "strategy": "merge",
                    "unique_key": ["stock_pk"],
                }
            },
        },
    }
    check_passes(
        "check_model_primary_key", custom_checks_dir=CUSTOM_CHECKS, model=model
    )
    model["config"]["unique_key"] = ["warehouse_id", "stock_pk"]
    check_fails(
        "check_model_primary_key",
        custom_checks_dir=CUSTOM_CHECKS,
        model=model,
        match="dbt incremental unique_key",
    )


def test_seed_csv_size(tmp_path, monkeypatch):
    monkeypatch.setenv("DBT_PROJECT_DIR", str(tmp_path))
    seed_csv = tmp_path / "seeds" / "seed_colors.csv"
    seed_csv.parent.mkdir()
    seed_csv.write_bytes(b"color\nred\n")
    limit = seed_csv.stat().st_size
    kwargs = {
        "custom_checks_dir": CUSTOM_CHECKS,
        "seed": {"original_file_path": "seeds/seed_colors.csv"},
        "max_bytes": limit,
    }

    check_passes("check_seed_csv_size", **kwargs)
    seed_csv.write_bytes(b"color\nred\nblue\n")
    check_fails("check_seed_csv_size", match=f"limit is {limit}", **kwargs)
