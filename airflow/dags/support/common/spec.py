from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class PipelineSpec:
    """All pipeline-specific values consumed by the common runtime."""

    source_id: str
    ingest_callable: str
    product_id: str
    dbt_project_dir: Path
    dbt_selector: str
    source_database_path: Path
    database_path: Path
    pipeline_state_path: Path
    releases_root: Path
    project_root: Path
    project_venv: Path
    dataset_name: str = "raw"
    source_version_table: str | None = None
    source_version_field: str | None = None

    @classmethod
    def from_dict(cls, values: dict[str, Any]) -> PipelineSpec:
        return cls(
            source_id=str(values["source_id"]),
            ingest_callable=str(values["ingest_callable"]),
            product_id=str(values["product_id"]),
            dbt_project_dir=Path(values["dbt_project_dir"]),
            dbt_selector=str(values["dbt_selector"]),
            source_database_path=Path(values["source_database_path"]),
            database_path=Path(values["database_path"]),
            pipeline_state_path=Path(values["pipeline_state_path"]),
            releases_root=Path(values["releases_root"]),
            project_root=Path(values["project_root"]),
            project_venv=Path(values["project_venv"]),
            dataset_name=str(values.get("dataset_name", "raw")),
            source_version_table=_optional_str(values.get("source_version_table")),
            source_version_field=_optional_str(values.get("source_version_field")),
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            key: str(value) if isinstance(value, Path) else value
            for key, value in asdict(self).items()
        }


def _optional_str(value: Any) -> str | None:
    return str(value) if value is not None else None
