from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

_A_UPDATE = ("event-003", "A", 12, "12:00")
_BATCHES = (
    (("event-001", "A", 10, "10:00"), ("event-002", "B", 5, "10:05")),
    (_A_UPDATE, ("event-004", "C", 7, "12:05")),
    (("event-005", "A", 9, "11:00"), _A_UPDATE),
)


def generate_batches(source_dir: Path, through_batch: int) -> list[Path]:
    """Publish a deterministic prefix of the fixture as immutable JSONL files."""
    if not 1 <= through_batch <= len(_BATCHES):
        raise ValueError(f"through_batch must be between 1 and {len(_BATCHES)}")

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
    args = parser.parse_args()
    for path in generate_batches(args.source_dir, args.through_batch):
        print(path)


if __name__ == "__main__":
    main()
