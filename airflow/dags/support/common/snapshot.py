from __future__ import annotations

import hashlib
import json
import os
import tarfile
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import duckdb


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
    artifact_type: str = "duckdb"

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2, sort_keys=True) + "\n"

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


@dataclass(frozen=True)
class DuckDBSnapshot:
    """A DuckDB file and its matching native dlt pipeline state."""

    manifest: BatchManifest
    database_path: Path
    state_path: Path

    @classmethod
    def create(
        cls,
        *,
        root: Path,
        database_path: Path,
        state_path: Path,
        source_id: str,
        batch_id: str,
        dlt_version: str,
        source_version: str | None,
        table_row_counts: dict[str, int],
    ) -> DuckDBSnapshot:
        files = (
            _artifact(root, database_path, "duckdb_snapshot"),
            _artifact(root, state_path, "dlt_pipeline_state"),
        )
        manifest = BatchManifest(
            format_version=3,
            source_id=source_id,
            batch_id=batch_id,
            created_at=datetime.now(UTC).isoformat(),
            dlt_version=dlt_version,
            source_version=source_version,
            record_count=sum(table_row_counts.values()),
            payload_checksum=files[0].sha256,
            schema={"dataset_tables": table_row_counts},
            files=files,
        )
        return cls(manifest, database_path, state_path)

    @classmethod
    def materialized(cls, root: Path, manifest: BatchManifest) -> DuckDBSnapshot:
        database_file = _one_file(manifest, _DATABASE_ROLES, "DuckDB snapshot")
        state_file = _optional_file(manifest, _STATE_ROLES, "state archive")
        return cls(
            manifest=manifest,
            database_path=safe_artifact_path(root, database_file.path),
            state_path=(
                safe_artifact_path(root, state_file.path)
                if state_file
                else root / ".no-pipeline-state"
            ),
        )

    @classmethod
    def accepted(
        cls, manifest: BatchManifest, database_path: Path, state_path: Path
    ) -> DuckDBSnapshot:
        return cls(manifest, database_path, state_path)

    def validate(self) -> None:
        database_file = _one_file(self.manifest, _DATABASE_ROLES, "DuckDB snapshot")
        _validate_file(self.database_path, database_file, "DuckDB snapshot")
        with duckdb.connect(str(self.database_path), read_only=True) as connection:
            connection.execute("SELECT 1").fetchone()

        state_file = _optional_file(self.manifest, _STATE_ROLES, "state archive")
        if state_file is None:
            if self.state_path.exists():
                raise RuntimeError(f"Unexpected dlt pipeline state: {self.state_path}")
            return
        _validate_file(self.state_path, state_file, "dlt pipeline state")

    def is_valid(self) -> bool:
        try:
            self.validate()
        except (OSError, RuntimeError, duckdb.Error):
            return False
        return True

    def matches(self, database_path: Path, state_path: Path) -> bool:
        return DuckDBSnapshot.accepted(
            self.manifest, database_path, state_path
        ).is_valid()

    def promote_to(self, database_path: Path, state_path: Path) -> DuckDBSnapshot:
        database_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_file = _optional_file(self.manifest, _STATE_ROLES, "state archive")
        if state_file is not None:
            os.replace(self.state_path, state_path)
        elif state_path.exists():
            state_path.unlink()
        os.replace(self.database_path, database_path)
        promoted = DuckDBSnapshot.accepted(self.manifest, database_path, state_path)
        promoted.validate()
        return promoted

    def extract_state_to(self, pipelines_dir: Path) -> None:
        if _optional_file(self.manifest, _STATE_ROLES, "state archive") is None:
            return
        extract_pipeline_state(self.state_path, pipelines_dir)


def archive_pipeline_state(pipelines_dir: Path, archive_path: Path) -> None:
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive_path, "w") as archive:
        for path in sorted(pipelines_dir.rglob("*")):
            if path.is_symlink():
                raise RuntimeError(f"dlt pipeline state contains a symlink: {path}")
            info = archive.gettarinfo(
                str(path), arcname=path.relative_to(pipelines_dir).as_posix()
            )
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            info.mtime = 0
            if path.is_file():
                with path.open("rb") as handle:
                    archive.addfile(info, handle)
            else:
                archive.addfile(info)


def extract_pipeline_state(archive_path: Path, pipelines_dir: Path) -> None:
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive_path, "r") as archive:
        for member in archive.getmembers():
            member_path = Path(member.name)
            if member_path.is_absolute() or ".." in member_path.parts:
                raise RuntimeError(f"Unsafe dlt pipeline-state path: {member.name}")
            if member.issym() or member.islnk():
                raise RuntimeError(f"dlt pipeline state contains a link: {member.name}")
        archive.extractall(pipelines_dir, filter="data")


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


_DATABASE_ROLES = {"duckdb_snapshot", "__duckdb_snapshot__"}
_STATE_ROLES = {"dlt_pipeline_state", "__dlt_pipeline_state__"}


def _artifact(root: Path, path: Path, role: str) -> ArtifactFile:
    return ArtifactFile(
        path=path.relative_to(root).as_posix(),
        role=role,
        size_bytes=path.stat().st_size,
        sha256=file_sha256sum(path),
    )


def _one_file(
    manifest: BatchManifest, roles: set[str], description: str
) -> ArtifactFile:
    files = [file for file in manifest.files if file.role in roles]
    if manifest.artifact_type != "duckdb" or len(files) != 1:
        raise RuntimeError(
            f"Batch {manifest.source_id}/{manifest.batch_id} has invalid {description}"
        )
    return files[0]


def _optional_file(
    manifest: BatchManifest, roles: set[str], description: str
) -> ArtifactFile | None:
    files = [file for file in manifest.files if file.role in roles]
    if len(files) > 1:
        raise RuntimeError(
            f"Batch {manifest.source_id}/{manifest.batch_id} has multiple "
            f"{description}s"
        )
    return files[0] if files else None


def _validate_file(path: Path, expected: ArtifactFile, description: str) -> None:
    if not path.is_file():
        raise RuntimeError(f"{description} is missing: {path}")
    if path.stat().st_size != expected.size_bytes:
        raise RuntimeError(f"{description} size mismatch: {path}")
    actual_checksum = file_sha256sum(path)
    if actual_checksum != expected.sha256:
        raise RuntimeError(
            f"{description} checksum mismatch: expected {expected.sha256}, "
            f"got {actual_checksum}"
        )
