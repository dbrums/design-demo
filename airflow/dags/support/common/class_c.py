from __future__ import annotations

import hashlib
import re


def deterministic_batch_id(source_id: str, airflow_run_id: str) -> str:
    safe_source = re.sub(r"[^a-zA-Z0-9_]+", "_", source_id).strip("_")
    digest = hashlib.sha256(f"{source_id}\0{airflow_run_id}".encode()).hexdigest()[:24]
    return f"{safe_source}_{digest}"


SOURCE_TRANSITIONS = {
    "CAPTURED": {"LOADED", "FAILED"},
    "LOADED": {"ACCEPTED", "FAILED"},
    "ACCEPTED": set(),
    "FAILED": {"CAPTURED"},
}


def validate_source_transition(current: str, target: str) -> None:
    if target not in SOURCE_TRANSITIONS.get(current, set()):
        raise ValueError(f"Invalid source checkpoint transition: {current} -> {target}")
