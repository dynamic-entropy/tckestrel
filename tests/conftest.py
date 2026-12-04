from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture(autouse=True)
def _do_not_load_checkout_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """A filled secrets/tckestrel.env must not leak into the suite."""
    monkeypatch.setattr("tckestrel.prepare.load_project_secrets", lambda start: None)
