from pathlib import Path

UNIT = Path("deploy/tckestrel.service")
TOKENS = (
    "__TCKESTREL_USER__",
    "__TCKESTREL_WORKDIR__",
    "__TCKESTREL_BIN__",
    "__TCKESTREL_CONFIG__",
    "__TCKESTREL_LOG__",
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
    assert "ExecStart=__TCKESTREL_BIN__ run -c __TCKESTREL_CONFIG__" in text
    assert "StandardOutput=append:__TCKESTREL_LOG__" in text
    assert "StandardError=append:__TCKESTREL_LOG__" in text