from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from random import Random
from tempfile import NamedTemporaryFile
from uuid import NAMESPACE_URL, uuid5

QUIZ_1 = "331a0944-56a2-5a77-9687-b96f5d950cb7"
QUIZ_2 = "b8b8eb61-3375-5ec3-9154-ee382f083baf"
QUIZ_3 = "82d9170b-2d7c-5e76-8ffb-8dd1a99799dd"
FALL_QUIZ = "e45b704d-a4c2-52dc-88b5-e3a21e08b4c4"
ANOMALY_QUIZ = "543b807d-06b5-50ef-9e5d-c87a9ee5e0c9"

FIRST_DAY = datetime(2027, 1, 11, 9, tzinfo=UTC)
ANOMALY_DAY = datetime(2027, 2, 5, 9, tzinfo=UTC)
ACTIVITY_KINDS = (("quiz", "A"), ("quiz", "B"), ("practice", "C"), ("practice", "D"))

type Activity = dict[str, str | int | float]


def timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def activity(
    activity_id: str,
    zone: int,
    score: float,
    completed: datetime,
    *,
    loaded: datetime | None = None,
    window: str = "Winter",
    kind: tuple[str, str] = ("quiz", "A"),
) -> Activity:
    return {
        "activity_id": activity_id,
        "zone": zone,
        "activity_type": kind[0],
        "activity_subtype": kind[1],
        "testing_window": window,
        "score": score,
        "completed_at": timestamp(completed),
        "loaded_at": timestamp(loaded or completed),
        "updated_at": timestamp(loaded or completed),
    }


def ordinary(
    name: str, zone: int, count: int, start: datetime, *, include_fall: bool = False
) -> list[Activity]:
    rng = Random(f"{name}/{zone}")
    rows = []
    for index in range(count):
        loaded = start + timedelta(seconds=rng.randrange(1800))
        fall = include_fall and index % 4 == 0
        completed = loaded - (
            timedelta(weeks=12) if fall else timedelta(seconds=rng.randrange(90))
        )
        rows.append(
            activity(
                str(
                    uuid5(
                        NAMESPACE_URL, f"cwe-api-dlt/activities/{name}/{zone}/{index}"
                    )
                ),
                zone,
                0.0 if rng.random() < 0.03 else round(rng.uniform(45, 100), 1),
                completed,
                loaded=loaded,
                window="Fall" if fall else "Winter",
                kind=rng.choice(ACTIVITY_KINDS),
            )
        )
    return rows


def write_fixture(path: Path, content: bytes) -> None:
    """Make a complete file visible atomically and preserve identical files."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent) as temporary:
        temporary.write(content)
        temporary.flush()
        try:
            os.link(temporary.name, path)
        except FileExistsError:
            if path.read_bytes() != content:
                raise ValueError(
                    f"Existing file has different contents: {path}"
                ) from None


def write_rows(path: Path, rows: list[Activity]) -> None:
    write_fixture(path, "".join(json.dumps(row) + "\n" for row in rows).encode())


def prepare_fixtures(directory: Path) -> None:
    second_day = FIRST_DAY + timedelta(days=1)
    third_day = FIRST_DAY + timedelta(days=2)
    quiz_1 = activity(QUIZ_1, 1, 70.0, FIRST_DAY)
    focus = (
        [
            quiz_1,
            activity(QUIZ_2, 2, 80.0, FIRST_DAY + timedelta(minutes=5)),
            activity(
                FALL_QUIZ,
                1,
                76.0,
                datetime(2026, 10, 19, 10, tzinfo=UTC),
                loaded=FIRST_DAY + timedelta(minutes=10),
                window="Fall",
            ),
        ],
        [
            {**quiz_1, "score": 85.0, "updated_at": timestamp(second_day)},
            activity(
                QUIZ_3,
                1,
                95.0,
                FIRST_DAY + timedelta(hours=6),
                loaded=second_day + timedelta(hours=3),
            ),
        ],
        [
            activity(
                QUIZ_1, 2, 60.0, datetime(2027, 1, 8, 11, tzinfo=UTC), loaded=third_day
            )
        ],
    )
    for number, examples in enumerate(focus, start=1):
        name = f"batch-{number:04}.jsonl"
        rows = list(examples)
        for zone in (1, 2):
            rows.extend(
                ordinary(
                    name,
                    zone,
                    500 - sum(row["zone"] == zone for row in examples),
                    FIRST_DAY + timedelta(days=number - 1, hours=4),
                    include_fall=number == 1,
                )
            )
        write_rows(directory / name, rows)

    write_rows(
        directory / "profiling/activities.jsonl",
        [
            *ordinary("profiling", 1, 1000, FIRST_DAY, include_fall=True),
            *ordinary("profiling", 2, 1000, FIRST_DAY, include_fall=True),
        ],
    )
    prepare_anomalies(directory)


def prepare_anomalies(directory: Path) -> None:
    arrival_times = {}
    previous: list[Activity] = []
    for offset in range(21, 0, -1):
        day = ANOMALY_DAY - timedelta(days=offset)
        name = f"day-{day:%Y-%m-%d}.jsonl"
        count = 480 + (offset % 3) * 20
        east = ordinary(name, 1, count, day)
        west = ordinary(name, 2, count, day)
        corrections = [revised(row, day) for row in previous[: 10 + offset % 8]]
        write_rows(
            directory / "history" / name, east + corrections + west[len(corrections) :]
        )
        arrival_times[name] = timestamp(day + timedelta(minutes=45 + offset % 12))
        previous = west[len(corrections) :]

    east = ordinary("anomaly", 1, 500, ANOMALY_DAY)
    west = [
        activity(ANOMALY_QUIZ, 2, 80.0, ANOMALY_DAY),
        *ordinary("anomaly", 2, 499, ANOMALY_DAY),
    ]
    cases = {
        "score": east
        + [
            {**row, "score": 100.0 if row["score"] == 100.0 else 0.0}
            if (row["activity_type"], row["activity_subtype"]) == ("quiz", "A")
            else row
            for row in west
        ],
        "volume": east,
        "lag": east + ordinary("lag", 2, 500, ANOMALY_DAY - timedelta(hours=5)),
        "mix": east
        + [
            {**row, "activity_type": "quiz", "activity_subtype": "A"}
            if row["activity_subtype"] == "C"
            else row
            for row in west
        ],
        "corrections": east
        + [revised(row, ANOMALY_DAY) for row in previous[:300]]
        + west[300:],
    }
    for case, rows in cases.items():
        write_rows(directory / "anomalies" / case / "batch-0004.jsonl", rows)
    write_rows(directory / "anomalies/volume/held-back.jsonl", west)
    clock = {
        "baseline_arrival_times": arrival_times,
        "batch_4_arrival": timestamp(ANOMALY_DAY + timedelta(hours=1)),
        "evaluate_at": timestamp(ANOMALY_DAY + timedelta(days=1)),
    }
    write_fixture(
        directory / "history/clock.json", (json.dumps(clock, indent=2) + "\n").encode()
    )


def revised(row: Activity, when: datetime) -> Activity:
    score = float(row["score"])
    return {
        **row,
        "score": round(score - 5 if score >= 5 else score + 5, 1),
        "updated_at": timestamp(when),
    }
