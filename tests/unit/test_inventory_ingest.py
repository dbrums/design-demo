import json

import duckdb
import pytest
from support.common.ingestion import run_ingest
from support.inventory.generate import generate_batches


def test_inventory_generator_preserves_existing_batches(tmp_path):
    [first] = generate_batches(tmp_path, 1)
    original = first.read_bytes()
    assert generate_batches(tmp_path, 2)[0] == first
    assert first.read_bytes() == original

    first.write_text("changed\n", encoding="utf-8")
    with pytest.raises(ValueError, match="different contents"):
        generate_batches(tmp_path, 2)
    assert first.read_text(encoding="utf-8") == "changed\n"


def test_inventory_generator_scales_batches_and_preserves_arrival_patterns(tmp_path):
    [first] = generate_batches(tmp_path, 1, extra_rows=100)
    original = first.read_bytes()
    paths = generate_batches(tmp_path, 3, extra_rows=100)
    assert first.read_bytes() == original
    batches = [
        [json.loads(line) for line in path.read_text().splitlines()] for path in paths
    ]
    assert [len(batch) for batch in batches] == [102, 102, 102]
    initial, updates, arrivals = [batch[2:] for batch in batches]
    assert len({event["warehouse_id"] for event in initial}) == 24
    assert (
        len({event["warehouse_id"] for event in initial if event["sku"] == "sku-1"})
        == 24
    )
    assert any(event["quantity_on_hand"] == 0 for event in initial)

    previous = {event["event_id"]: event for event in updates}
    duplicate = next(event for event in arrivals if event["event_id"] in previous)
    assert {**duplicate, "source_batch": 2} == previous[duplicate["event_id"]]
    late = next(event for event in arrivals if event["event_id"] == "profile-3-31")
    assert late["occurred_at"] < previous["profile-2-31"]["occurred_at"]

    with pytest.raises(ValueError, match="different contents"):
        generate_batches(tmp_path, 1, extra_rows=101)


def test_inventory_lands_new_batches_and_keeps_late_and_duplicate_events(
    tmp_path, monkeypatch
):
    source_dir = tmp_path / "inventory_source_data"
    landing = tmp_path / "landing"
    monkeypatch.setenv("INVENTORY_SOURCE_DATA_DIR", str(source_dir))

    def ingest():
        return run_ingest(
            ingest_callable="support.inventory.ingest:run_ingest",
            landing_url=str(landing),
            pipelines_dir=tmp_path / "dlt",
            dataset_name="inventory",
        )["load_ids"]

    [first_batch] = generate_batches(source_dir, 1)
    [first_load] = ingest()
    generate_batches(source_dir, 2)
    [second_load] = ingest()
    first_batch.touch()
    assert ingest() == []
    generate_batches(source_dir, 3)
    [third_load] = ingest()
    assert ingest() == []

    dataset = landing / "inventory"
    markers = [
        json.loads(line)
        for path in (dataset / "_dlt_loads").glob("*.jsonl")
        for line in path.read_text(encoding="utf-8").splitlines()
    ]
    assert len(markers) == 3
    assert {marker["load_id"] for marker in markers} == {
        first_load,
        second_load,
        third_load,
    }
    assert all(marker["status"] == 0 for marker in markers)

    file_glob = str(dataset / "events/load_date=*/load_id=*/*.jsonl*")
    with duckdb.connect() as connection:
        batches = connection.execute(
            """
            select source_batch, cast(load_id as varchar), count(*)
            from read_json_auto(?, hive_partitioning=true)
            group by source_batch, load_id
            order by source_batch
            """,
            [file_glob],
        ).fetchall()
        arrivals = connection.execute(
            """
            select event_id, source_batch, quantity_on_hand, occurred_at
            from read_json_auto(?)
            where event_id in ('event-003', 'event-005')
            order by source_batch, event_id
            """,
            [file_glob],
        ).fetchall()

    assert batches == [(1, first_load, 2), (2, second_load, 2), (3, third_load, 2)]
    original, duplicate, late = arrivals
    assert original[:3] == ("event-003", 2, 12)
    assert duplicate == ("event-003", 3, 12, original[3])
    assert late[:3] == ("event-005", 3, 9)
    assert late[3] < original[3]
