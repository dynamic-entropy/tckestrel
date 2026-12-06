import os
import subprocess
from pathlib import Path

import pytest

from tckestrel.home import forget_home
from tckestrel.prepare import PrepareError, discover_user_proxy, load_project_secrets


def test_tckestrel_env_points_at_the_file(tmp_path: Path, monkeypatch) -> None:
    env_file = tmp_path / "elsewhere.env"
    env_file.write_text(
        "TCKESTREL_RUCIO_DB_USER=from-file\n"
        "TCKESTREL_RUCIO_DB_PASSWORD=secret\n",
        encoding="utf-8",
    )
    home = tmp_path / "home"
    home.mkdir()
    (home / "tckestrel.env").write_text(
        "TCKESTREL_RUCIO_DB_USER=from-home\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("TCKESTREL_ENV", str(env_file))
    monkeypatch.setenv("TCKESTREL_HOME", str(home))
    monkeypatch.delenv("TCKESTREL_RUCIO_DB_USER", raising=False)
    monkeypatch.delenv("TCKESTREL_RUCIO_DB_PASSWORD", raising=False)
    monkeypatch.setattr("tckestrel.prepare.discover_user_proxy", lambda: None)
    forget_home()
    load_project_secrets()
    assert os.environ["TCKESTREL_RUCIO_DB_USER"] == "from-file"
    assert os.environ["TCKESTREL_RUCIO_DB_PASSWORD"] == "secret"


def test_env_file_is_discovered_in_the_home(tmp_path: Path, monkeypatch) -> None:
    home = tmp_path / "home"
    home.mkdir()
    (home / "tckestrel.env").write_text(
        "TCKESTREL_RUCIO_DB_DSN=host:1521/service\n"
        "_condor_SEC_TOKEN_DIRECTORY=/tokens\n",
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text(
        "TCKESTREL_RUCIO_DB_DSN=from-dot-env\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("TCKESTREL_ENV", raising=False)
    monkeypatch.setenv("TCKESTREL_HOME", str(home))
    monkeypatch.delenv("TCKESTREL_RUCIO_DB_DSN", raising=False)
    monkeypatch.delenv("_condor_SEC_TOKEN_DIRECTORY", raising=False)
    monkeypatch.setattr("tckestrel.prepare.discover_user_proxy", lambda: None)
    forget_home()
    load_project_secrets()
    assert os.environ["TCKESTREL_RUCIO_DB_DSN"] == "host:1521/service"
    assert os.environ["_condor_SEC_TOKEN_DIRECTORY"] == "/tokens"


def test_a_set_variable_is_left_alone(tmp_path: Path, monkeypatch) -> None:
    home = tmp_path / "home"
    home.mkdir()
    (home / "tckestrel.env").write_text(
        "TCKESTREL_RUCIO_DB_USER=from-file\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("TCKESTREL_ENV", raising=False)
    monkeypatch.setenv("TCKESTREL_HOME", str(home))
    monkeypatch.setenv("TCKESTREL_RUCIO_DB_USER", "already")
    monkeypatch.setattr("tckestrel.prepare.discover_user_proxy", lambda: None)
    forget_home()
    load_project_secrets()
    assert os.environ["TCKESTREL_RUCIO_DB_USER"] == "already"


def test_missing_tckestrel_env_is_an_error(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("TCKESTREL_ENV", str(tmp_path / "missing.env"))
    monkeypatch.setattr("tckestrel.prepare.discover_user_proxy", lambda: None)
    with pytest.raises(PrepareError, match="TCKESTREL_ENV"):
        load_project_secrets()


def test_discover_user_proxy_uses_voms_proxy_info(
    tmp_path: Path, monkeypatch
) -> None:
    proxy = tmp_path / "x509up"
    proxy.write_text("proxy\n", encoding="utf-8")
    monkeypatch.delenv("X509_USER_PROXY", raising=False)

    def run(argv, **kwargs):
        assert argv == ["voms-proxy-info", "--path"]
        return subprocess.CompletedProcess(argv, 0, stdout=f"{proxy}\n", stderr="")

    monkeypatch.setattr("tckestrel.prepare.subprocess.run", run)
    discover_user_proxy()
    assert os.environ["X509_USER_PROXY"] == str(proxy)


def test_discover_user_proxy_leaves_an_existing_value(monkeypatch) -> None:
    monkeypatch.setenv("X509_USER_PROXY", "/already/set")

    def run(*args, **kwargs):
        raise AssertionError("voms-proxy-info should not run")

    monkeypatch.setattr("tckestrel.prepare.subprocess.run", run)
    discover_user_proxy()
    assert os.environ["X509_USER_PROXY"] == "/already/set"


def test_discover_user_proxy_ignores_a_failed_lookup(monkeypatch) -> None:
    monkeypatch.delenv("X509_USER_PROXY", raising=False)

    def run(argv, **kwargs):
        return subprocess.CompletedProcess(argv, 1, stdout="", stderr="no proxy")

    monkeypatch.setattr("tckestrel.prepare.subprocess.run", run)
    discover_user_proxy()
    assert "X509_USER_PROXY" not in os.environ
