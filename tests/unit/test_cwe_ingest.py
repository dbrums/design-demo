import inspect

from support.cwe import ingest


def test_cwe_source_defines_replace_only_flat_resources() -> None:
    source = ingest.cwe_source()

    assert set(source.resources.keys()) == {"version", "weakness", "category", "view"}
    assert all(
        resource.write_disposition == "replace"
        for resource in source.resources.values()
    )
    assert all(
        resource.max_table_nesting == 0 for resource in source.resources.values()
    )


def test_ingest_entrypoint_accepts_only_duckdb_runtime_paths() -> None:
    parameters = inspect.signature(ingest.run_ingest).parameters

    assert set(parameters) == {"database_path", "pipelines_dir"}
