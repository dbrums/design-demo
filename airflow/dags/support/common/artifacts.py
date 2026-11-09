from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any


@dataclass(frozen=True)
class ArtifactFile:
    path: str
    role: str
    size_bytes: int
    sha256: str


@dataclass(frozen=True)
class BatchManifest:
    format_version: int
    source_id: str
    batch_id: str
    created_at: str
    dlt_version: str
    source_version: str | None
    record_count: int
    payload_checksum: str
    schema: dict[str, Any] | None
    files: tuple[ArtifactFile, ...]
    artifact_type: str = "jsonl"

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.as_dict(), indent=2, sort_keys=True) + "\n"

    @classmethod
    def from_json(cls, value: str | dict[str, Any]) -> BatchManifest:
        payload = json.loads(value) if isinstance(value, str) else value.copy()
        payload.setdefault("schema", None)
        payload.setdefault("artifact_type", "jsonl")
        files = []
        for item in payload["files"]:
            item = item.copy()
            item.setdefault("role", item.pop("table_name", "artifact"))
            item.pop("row_count", None)
            files.append(ArtifactFile(**item))
        payload["files"] = tuple(files)
        return cls(**payload)

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.to_json().encode()).hexdigest()


def create_duckdb_snapshot_manifest(
    *,
    root: Path,
    database_path: Path,
    pipeline_state_path: Path | None,
    source_id: str,
    batch_id: str,
    dlt_version: str,
    source_version: str | None,
    table_row_counts: dict[str, int],
) -> BatchManifest:
    """Describe one complete DuckDB source-state snapshot."""
    relative_path = database_path.relative_to(root).as_posix()
    checksum = file_sha256sum(database_path)
    record_count = sum(table_row_counts.values())
    files = [
        ArtifactFile(
            path=relative_path,
            role="duckdb_snapshot",
            size_bytes=database_path.stat().st_size,
            sha256=checksum,
        )
    ]
    if pipeline_state_path is not None:
        state_relative_path = pipeline_state_path.relative_to(root).as_posix()
        files.append(
            ArtifactFile(
                path=state_relative_path,
                role="dlt_pipeline_state",
                size_bytes=pipeline_state_path.stat().st_size,
                sha256=file_sha256sum(pipeline_state_path),
            )
        )
    return BatchManifest(
        format_version=3,
        source_id=source_id,
        batch_id=batch_id,
        created_at=datetime.now(UTC).isoformat(),
        dlt_version=dlt_version,
        source_version=source_version,
        record_count=record_count,
        payload_checksum=checksum,
        schema={
            "dataset_tables": table_row_counts,
        },
        files=tuple(files),
        artifact_type="duckdb",
    )


def file_sha256sum(path: Path) -> str:
    checksum = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def safe_artifact_path(root: Path, relative_path: str) -> Path:
    pure_path = PurePosixPath(relative_path)
    if pure_path.is_absolute() or ".." in pure_path.parts:
        raise ValueError(f"Unsafe artifact path: {relative_path}")
    return root.joinpath(*pure_path.parts)
