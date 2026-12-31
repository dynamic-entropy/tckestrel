"""Reading how long the storage proxy is good for."""

from __future__ import annotations

from pathlib import Path

import pytest

from helpers import certificate
from tckestrel import proxy
from tckestrel.proxy import ProxyError, require_proxy_time

DAY = 86400


@pytest.fixture
def path(tmp_path: Path) -> Path:
    file = tmp_path / "x509up"
    file.write_text(certificate(2), encoding="utf-8")
    return file


def _voms(monkeypatch: pytest.MonkeyPatch, answer: tuple[int, str] | None) -> None:
    """``voms-proxy-info`` gives this answer, or is not installed."""
    real = proxy._run
    monkeypatch.setattr(proxy.shutil, "which", lambda name: answer and name)
    monkeypatch.setattr(
        proxy, "_run", lambda cmd: real(cmd) if cmd[0] == "openssl" else answer
    )


@pytest.mark.parametrize("answer", [None, (1, "")])
def test_the_certificate_decides_without_attributes(
    path: Path, monkeypatch: pytest.MonkeyPatch, answer: tuple[int, str] | None
) -> None:
    _voms(monkeypatch, answer)
    require_proxy_time(path, 2 * DAY - 60)
    with pytest.raises(ProxyError, match=r"has 48\.0 h left, and a job needs 72\.0 h"):
        require_proxy_time(path, 3 * DAY)


def test_attributes_that_end_first_decide(
    path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _voms(monkeypatch, (0, "3600"))
    require_proxy_time(path, 3000)
    with pytest.raises(ProxyError, match=r"1\.0 h left"):
        require_proxy_time(path, 7200)


def test_a_file_that_is_no_certificate_is_an_error(tmp_path: Path) -> None:
    junk = tmp_path / "junk"
    junk.write_text("junk", encoding="utf-8")
    with pytest.raises(ProxyError, match="cannot read the proxy"):
        require_proxy_time(junk, 1)
