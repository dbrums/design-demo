from __future__ import annotations

import argparse
import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

_A_UPDATE = ("event-003", "A", 12, "12:00")
_BATCHES = (
    (("event-001", "A", 10, "10:00"), ("event-002", "B", 5, "10:05")),
    (_A_UPDATE, ("event-004", "C", 7, "12:05")),
    (("event-005", "A", 9, "11:00"), _A_UPDATE),
)
_PROFILE_START = datetime(2026, 11, 16, 8, tzinfo=UTC)
_PROFILE_WAREHOUSES = 24


def _profile_events(batch: int, row_count: int) -> Iterator[dict[str, str | int]]:
    # The second batch updates existing keys and introduces new ones.
    start = row_count // 4 if batch > 1 else 0
    for index in range(start, start + row_count):
        event_batch = 2 if batch == 3 and index % 10 == 0 else batch
        hours = 4 * (event_batch - 1)
        if batch == 3 and index % 10 in (1, 2):
            hours = 2  # Late arrivals occurred before the second batch's updates.
        occurred_at = _PROFILE_START + timedelta(hours=hours, minutes=(index * 7) % 120)
        sku_index, warehouse_index = divmod(index, _PROFILE_WAREHOUSES)
        yield {
            "event_id": f"profile-{event_batch}-{index}",
            "warehouse_id": f"warehouse-{warehouse_index + 2}",
            "sku": f"sku-{sku_index + 1}",
            "quantity_on_hand": (index * 37 + event_batch * 61) % 251
            if index % 17
            else 0,
            "occurred_at": occurred_at.isoformat().replace("+00:00", "Z"),
        }


def generate_batches(
    source_dir: Path, through_batch: int, *, extra_rows: int = 0
) -> list[Path]:
    """Publish a deterministic prefix of the fixture as immutable JSONL files."""
    if not 1 <= through_batch <= len(_BATCHES):
        raise ValueError(f"through_batch must be between 1 and {len(_BATCHES)}")
    if extra_rows < 0:
        raise ValueError("extra_rows must be non-negative")

    source_dir.mkdir(parents=True, exist_ok=True)
    paths = []
    for number, batch in enumerate(_BATCHES[:through_batch], start=1):
        path = source_dir / f"batch-{number:04d}.jsonl"
        events = [
            {
                "event_id": event_id,
                "warehouse_id": "warehouse-1",
                "sku": sku,
                "quantity_on_hand": quantity,
                "occurred_at": f"2026-11-16T{time}:00Z",
            }
            for event_id, sku, quantity, time in batch
        ]
        events.extend(_profile_events(number, extra_rows))
        content = "".join(
            json.dumps({**event, "source_batch": number}) + "\n" for event in events
        ).encode("utf-8")
        with NamedTemporaryFile(dir=source_dir, delete_on_close=False) as temporary:
            temporary.write(content)
            temporary.flush()
            try:
                # Publish only complete files, without replacing an existing batch.
                os.link(temporary.name, path)
            except FileExistsError:
                existing = path.read_bytes()
                legacy = "".join(json.dumps(event) + "\n" for event in events).encode(
                    "utf-8"
                )
                if existing == legacy:
                    # Upgrade the original fixture format without changing its events.
                    os.replace(temporary.name, path)
                elif existing != content:
                    raise ValueError(
                        f"Existing inventory batch has different contents: {path}"
                    ) from None
        paths.append(path)
    return paths


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate numbered inventory JSONL batches"
    )
    parser.add_argument(
        "--source-dir", type=Path, default=Path("inventory_source_data")
    )
    parser.add_argument(
        "--through-batch", type=int, required=True, choices=range(1, len(_BATCHES) + 1)
    )
    parser.add_argument(
        "--extra-rows",
        type=int,
        default=0,
        help="Add this many deterministic profiling rows per batch",
    )
    args = parser.parse_args()
    for path in generate_batches(
        args.source_dir, args.through_batch, extra_rows=args.extra_rows
    ):
        print(path)


if __name__ == "__main__":
    main()
