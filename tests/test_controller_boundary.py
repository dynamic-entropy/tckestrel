from pathlib import Path


def test_controller_does_not_touch_condor_or_files() -> None:
    source = Path("src/tckestrel/controller.py").read_text(encoding="utf-8")
    for banned in ("condor_submit", "condor_q", "open(", "write_text", "loop.pid"):
        assert banned not in source
