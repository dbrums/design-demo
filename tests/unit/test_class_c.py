import pytest
from support.common.class_c import (
    deterministic_batch_id,
    validate_source_transition,
)


def test_batch_id_is_stable_and_scoped_to_source() -> None:
    first = deterministic_batch_id("cwe api", "manual__2026-11-07")

    assert first == deterministic_batch_id("cwe api", "manual__2026-11-07")
    assert first.startswith("cwe_api_")
    assert first != deterministic_batch_id("another", "manual__2026-11-07")


def test_source_transition_rejects_skipping_loaded() -> None:
    with pytest.raises(ValueError, match="CAPTURED -> ACCEPTED"):
        validate_source_transition("CAPTURED", "ACCEPTED")
