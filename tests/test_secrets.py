import os
from pathlib import Path

from tckestrel.prepare import load_secrets_dir

REPO = Path(__file__).resolve().parents[1]
ENV_FILE = REPO / "secrets" / "tckestrel.env"
EMPTY_KEYS = (
    "TCKESTREL_RUCIO_DB_USER",
    "TCKESTREL_RUCIO_DB_PASSWORD",
    "TCKESTREL_RUCIO_DB_DSN",
)


def test_committed_secrets_file_has_empty_values() -> None:
    found = {key: False for key in EMPTY_KEYS}
    for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        key, sep, value = line.partition("=")
        if not sep:
            continue
        key = key.strip()
        if key in found:
            found[key] = True
            assert value.strip() == ""
    assert all(found.values())


def test_secrets_dir_fills_missing_values_and_the_proxy(tmp_path: Path, monkeypatch) -> None:
    directory = tmp_path / "secrets"
    directory.mkdir()
    (directory / "tckestrel.env").write_text(
        "TCKESTREL_RUCIO_DB_USER=from-file\n"
        "TCKESTREL_RUCIO_DB_PASSWORD=secret\n"
        "TCKESTREL_RUCIO_DB_DSN=host:1521/service\n"
        "_condor_SEC_CLIENT_AUTHENTICATION_METHODS=IDTOKENS\n",
        encoding="utf-8",
    )
    proxy = directory / "x509up"
    proxy.write_text("proxy\n", encoding="utf-8")
    (directory / "tokens").mkdir()
    (directory / "tokens" / "schedd").write_text("token\n", encoding="utf-8")
    monkeypatch.setenv("TCKESTREL_RUCIO_DB_USER", "already")
    for name in (
        "TCKESTREL_RUCIO_DB_PASSWORD",
        "TCKESTREL_RUCIO_DB_DSN",
        "X509_USER_PROXY",
        "_condor_SEC_CLIENT_AUTHENTICATION_METHODS",
        "_condor_SEC_TOKEN_DIRECTORY",
    ):
        monkeypatch.delenv(name, raising=False)
    load_secrets_dir(directory)
    assert os.environ["TCKESTREL_RUCIO_DB_USER"] == "already"
    assert os.environ["TCKESTREL_RUCIO_DB_PASSWORD"] == "secret"
    assert os.environ["X509_USER_PROXY"] == str(proxy)
    assert os.environ["_condor_SEC_TOKEN_DIRECTORY"] == str(directory / "tokens")
    assert os.environ["_condor_SEC_CLIENT_AUTHENTICATION_METHODS"] == "IDTOKENS"


def test_empty_token_dir_does_not_hide_condor_default(
    tmp_path: Path, monkeypatch
) -> None:
    directory = tmp_path / "secrets"
    directory.mkdir()
    (directory / "tokens").mkdir()
    monkeypatch.delenv("_condor_SEC_TOKEN_DIRECTORY", raising=False)
    load_secrets_dir(directory)
    assert "_condor_SEC_TOKEN_DIRECTORY" not in os.environ


def test_secrets_dir_does_not_override_an_existing_proxy(
    tmp_path: Path, monkeypatch
) -> None:
    directory = tmp_path / "secrets"
    directory.mkdir()
    proxy = directory / "x509up"
    proxy.write_text("proxy\n", encoding="utf-8")
    monkeypatch.setenv("X509_USER_PROXY", "/already/set")
    load_secrets_dir(directory)
    assert os.environ["X509_USER_PROXY"] == "/already/set"
