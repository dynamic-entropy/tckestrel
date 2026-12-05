from pathlib import Path

UNIT = Path("deploy/tckestrel.service")
TOKENS = (
    "__TCKESTREL_USER__",
    "__TCKESTREL_WORKDIR__",
    "__TCKESTREL_BIN__",
    "__TCKESTREL_HOME__",
    "__TCKESTREL_LOG__",
    "__TCKESTREL_PROXY__",
)


def test_unit_file_has_placeholders_and_no_host() -> None:
    text = UNIT.read_text(encoding="utf-8")
    for token in TOKENS:
        assert token in text
    for banned in ("vocms059", "rchauhan", "/home/grid", "prom"):
        assert banned not in text
    assert "Type=simple" in text
    assert "Restart=on-failure" in text
    assert "RestartSec=5" in text
    assert "KillSignal=SIGTERM" in text
    assert "TimeoutStopSec=120" in text
    assert "RestartPreventExitStatus=2" in text
    assert "Environment=X509_USER_PROXY=__TCKESTREL_PROXY__" in text
    assert "Environment=TCKESTREL_HOME=__TCKESTREL_HOME__" in text
    assert "ExecStart=__TCKESTREL_BIN__ run" in text
    assert "__TCKESTREL_CONFIG__" not in text
    assert "StandardOutput=append:__TCKESTREL_LOG__" in text
    assert "StandardError=append:__TCKESTREL_LOG__" in text


def test_unit_reads_an_env_file_and_the_example_has_no_secret() -> None:
    text = UNIT.read_text(encoding="utf-8")
    assert "EnvironmentFile=__TCKESTREL_ENV__" in text
    example = Path("deploy/tckestrel.env.example").read_text(encoding="utf-8")
    for key in (
        "TCKESTREL_RUCIO_DB_USER=",
        "TCKESTREL_RUCIO_DB_PASSWORD=",
        "TCKESTREL_RUCIO_DB_DSN=",
    ):
        assert key in example
    assert "vocms059" not in example
    assert "/home/grid" not in example


def test_python_is_pinned_below_3_15() -> None:
    project = Path("pyproject.toml").read_text(encoding="utf-8")
    assert 'requires-python = ">=3.11,<3.15"' in project
    assert 'htcondor>=24' in project
    dev = project.split("[dependency-groups]", 1)[1]
    assert "htcondor" in dev
    assert "oracledb" not in dev
    assert Path(".python-version").read_text(encoding="utf-8").strip() == "3.12"


def test_readme_names_run_and_drops_old_commands() -> None:
    readme = Path("README.md").read_text(encoding="utf-8")
    assert "tckestrel run --config" in readme
    assert "tckestrel run --dry-run" in readme
    assert "tckestrel run --test" in readme
    assert "--run-once" not in readme
    assert "tckestrel loop" not in readme
    assert "tckestrel submit" not in readme
    config = Path("docs/configuration.md").read_text(encoding="utf-8")
    assert "diracx" not in config
    assert "DIRAC" not in config
    assert "loop.submits_per_minute" in config
    assert "loop_state.json" in config


def test_readme_tells_the_operator_how_to_run_and_stop() -> None:
    readme = Path("README.md").read_text(encoding="utf-8")
    assert "The service runs this checkout." in readme
    assert "git pull" in readme
    assert "uv sync --no-dev --python 3.12" in readme
    assert "UV_INSTALL_DIR=/home/grid/rchauhan/.local/bin" in readme
    assert (
        "UV_PYTHON_INSTALL_DIR=/home/grid/rchauhan/.local/share/uv/python" in readme
    )
    assert "readlink -f .venv/bin/python" in readme
    assert "Opening a new shell does not repeat this." in readme
    assert (
        "TCKESTREL_HOME=/home/grid/rchauhan/campaign .venv/bin/tckestrel jobs"
        in readme
    )
    assert "tckestrel rm" not in readme
    assert "chmod 600 /home/grid/rchauhan/tckestrel/secrets/tckestrel.env" in readme
    assert "secrets/x509up" in readme
    assert "Puppet installs the unit." in readme
    assert "The operator does not install it" in readme
    assert (
        "TCKESTREL_HOME=/home/grid/rchauhan/campaign .venv/bin/tckestrel run"
        in readme
    )
    assert "Stopping the process leaves the jobs in the queue." in readme
    assert "Stopping the service leaves the jobs in the queue." in readme
    assert "A second `tckestrel run` exits 2." in readme
    assert "voms-proxy-info -file secrets/x509up -timeleft" in readme
    assert "rucio/setup.sh" not in readme
    assert "/afs/cern.ch" not in readme
