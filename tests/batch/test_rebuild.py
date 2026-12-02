import pytest

from cityflow.batch.rebuild import months


def test_months_crosses_year():
    assert months("2024-11", "2025-02") == [(2024, 11), (2024, 12), (2025, 1), (2025, 2)]


def test_months_single():
    assert months("2025-06", "2025-06") == [(2025, 6)]


def test_months_rejects_reversed_range():
    with pytest.raises(ValueError):
        months("2025-02", "2025-01")
