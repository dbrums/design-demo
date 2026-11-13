import pytest
from support.common.airflow_tasks import _build_load_selection

COMPLETED_LOAD = {
    "load_ids": ["123.456", "125.789"],
    "load_date": "2026-11-12",
}


def test_last_load_policy_selects_only_last_load() -> None:
    assert _build_load_selection(COMPLETED_LOAD, "last") == {
        "mode": "exact",
        "load_date": "2026-11-12",
        "load_id": "125.789",
    }


def test_all_load_policy_selects_every_load() -> None:
    assert _build_load_selection(COMPLETED_LOAD, "all") == {
        "mode": "load_ids",
        "load_ids": ["123.456", "125.789"],
    }


def test_unknown_load_policy_is_rejected() -> None:
    with pytest.raises(ValueError, match="multiple_load_policy"):
        _build_load_selection(COMPLETED_LOAD, "newest")
