from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES


@pytest.fixture(autouse=True)
def _forget_campaign_home(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each test reads ``TCKESTREL_HOME`` for itself."""
    from tckestrel.home import forget_home

    forget_home()
    monkeypatch.delenv("TCKESTREL_HOME", raising=False)
    yield
    forget_home()


@pytest.fixture(autouse=True)
def _do_not_load_checkout_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    """A filled tckestrel.env must not leak into the suite."""
    monkeypatch.setattr("tckestrel.prepare.load_project_secrets", lambda *args, **kwargs: None)
