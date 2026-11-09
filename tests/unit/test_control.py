import pytest
from support.common.control import _validate_source_transition
from support.common.ingestion import _batch_id


def test_batch_id_is_stable_and_scoped_to_source() -> None:
    first = _batch_id("cwe api", "manual__2026-11-07")

    assert first == _batch_id("cwe api", "manual__2026-11-07")
    assert first.startswith("cwe_api_")
    assert first != _batch_id("another", "manual__2026-11-07")


def test_control_rejects_skipping_loaded_source_transition() -> None:
    with pytest.raises(ValueError, match="CAPTURED -> ACCEPTED"):
        _validate_source_transition("CAPTURED", "ACCEPTED")
