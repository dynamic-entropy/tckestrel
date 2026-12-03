import logging
import sys

import pytest

from tckestrel.log import LogConfigError, configure, resolve_level


def test_resolve_level_flag_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TCKESTREL_LOG_LEVEL", "ERROR")
    assert resolve_level("DEBUG") == "DEBUG"


def test_resolve_level_uses_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TCKESTREL_LOG_LEVEL", "WARNING")
    assert resolve_level(None) == "WARNING"


def test_resolve_level_defaults_to_info(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TCKESTREL_LOG_LEVEL", raising=False)
    assert resolve_level(None) == "INFO"


def test_resolve_level_rejects_bad_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TCKESTREL_LOG_LEVEL", "verbose")
    with pytest.raises(
        LogConfigError,
        match=r"TCKESTREL_LOG_LEVEL must be DEBUG, INFO, WARNING, or ERROR",
    ):
        resolve_level(None)


def test_configure_twice_emits_one_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure("INFO")
    configure("DEBUG")
    logging.getLogger("tckestrel.prepare").info("hello")
    err = capsys.readouterr().err
    assert err.count("hello") == 1
    assert "INFO tckestrel.prepare: hello" in err


def test_configure_follows_the_current_stderr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import io

    configure("INFO")
    sink = io.StringIO()
    monkeypatch.setattr(sys, "stderr", sink)
    configure("INFO")
    logging.getLogger("tckestrel.run").error("visible")
    text = sink.getvalue()
    assert text.count("visible") == 1
    assert "ERROR tckestrel.run: visible" in text


def test_resolve_level_rejects_empty_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TCKESTREL_LOG_LEVEL", "")
    with pytest.raises(LogConfigError):
        resolve_level(None)