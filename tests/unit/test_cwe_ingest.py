import inspect
from types import SimpleNamespace

import pytest
from support.cwe import ingest


def test_cwe_source_defines_append_only_flat_resources() -> None:
    source = ingest.cwe_source()

    assert set(source.resources.keys()) == {"version", "weakness", "category", "view"}
    assert all(
        resource.write_disposition == "append" for resource in source.resources.values()
    )
    assert all(
        resource.max_table_nesting == 0 for resource in source.resources.values()
    )


def test_ingest_entrypoint_accepts_destination_from_common_runner() -> None:
    parameters = inspect.signature(ingest.run_ingest).parameters

    assert set(parameters) == {"destination", "dataset_name", "pipelines_dir"}


@pytest.mark.parametrize("load_ids", [[], ["snapshot-load"]])
def test_cwe_requires_a_snapshot_package(tmp_path, monkeypatch, load_ids) -> None:
    result = SimpleNamespace(loads_ids=load_ids)
    monkeypatch.setattr(
        ingest.dlt, "pipeline", lambda **_: SimpleNamespace(run=lambda _: result)
    )
    if load_ids:
        assert (
            ingest.run_ingest(
                destination="filesystem", dataset_name="cwe", pipelines_dir=tmp_path
            )
            is result
        )
    else:
        with pytest.raises(RuntimeError, match="CWE snapshot.*without a load ID"):
            ingest.run_ingest(
                destination="filesystem", dataset_name="cwe", pipelines_dir=tmp_path
            )
