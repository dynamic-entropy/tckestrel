import shutil
import signal
from pathlib import Path

from helpers import dump_controller, set_x509_proxy
from tckestrel.payload import Payload
from tckestrel.run import run_command
from tckestrel.scheduler import JobRecord, SubmitResult


class _Backend:
    def __init__(self) -> None:
        self.removed: list[str] = []
        self.submitted: list[object] = []

    def query(self, campaign_id: str) -> list[JobRecord]:
        return []

    def history(self, campaign_id: str) -> list[JobRecord]:
        return []

    def remove_jobs(self, ids: list[str]) -> int:
        self.removed.extend(ids)
        return len(ids)

    def submit(self, spec: object) -> SubmitResult:
        self.submitted.append(spec)
        return SubmitResult(id="1.0")


def _writable_one_link(tmp_path: Path, fixtures_dir: Path) -> Path:
    """Copy the fixture campaign so a submit does not write into tests/fixtures."""
    campaign = tmp_path / "campaign"
    shutil.copytree(fixtures_dir / "campaign", campaign)
    return dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="test-onelink",
        matrix=fixtures_dir / "one_link.csv",
        filelists_dir=campaign,
        plan={"read_size_bytes": 8_000_000, "max_session_bytes": 32_000_000},
    )


def test_run_once_submits_and_does_not_sleep(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: object
) -> None:
    slept: list[float] = []
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
        lambda config, arch=None: Payload(
            path=_binary(tmp_path), version="0.2.0", arch=arch, fetched=False
        ),
    )
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    set_x509_proxy(tmp_path, monkeypatch)
    code = run_command(
        str(_writable_one_link(tmp_path, fixtures_dir)),
        run_once=True,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: slept.append(seconds),
    )
    assert code == 0
    assert slept == []


def test_dry_run_does_not_open_the_schedd(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: object
) -> None:
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
        lambda config, arch=None: Payload(
            path=_binary(tmp_path), version="0.2.0", arch=arch, fetched=False
        ),
    )

    def fail_open(config: object) -> object:
        raise AssertionError("dry-run contacted the schedd")

    monkeypatch.setattr("tckestrel.run.open_backend", fail_open)
    set_x509_proxy(tmp_path, monkeypatch)
    code = run_command(
        str(_writable_one_link(tmp_path, fixtures_dir)),
        run_once=True,
        dry_run=True,
        validate=False,
        sleep=lambda seconds: None,
    )
    assert code == 0


def test_signal_during_a_pass_exits_zero(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: object
) -> None:
    calls = {"n": 0}

    def one_pass(*args: object, **kwargs: object) -> None:
        calls["n"] += 1
        signal.raise_signal(signal.SIGTERM)

    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="sig",
        matrix=fixtures_dir / "one_link.csv",
        filelists_dir=fixtures_dir / "campaign",
        submit={"prom_path": str(tmp_path / "prom")},
    )
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(yaml_path),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: (_ for _ in ()).throw(AssertionError("slept after SIGTERM")),
    )
    assert code == 0
    assert calls["n"] == 1


def test_bad_config_exits_2(tmp_path: Path) -> None:
    path = tmp_path / "bad.yaml"
    path.write_text("campaign_id: x\n", encoding="utf-8")
    code = run_command(str(path), run_once=True, dry_run=False, validate=False)
    assert code == 2


def _binary(tmp_path: Path) -> Path:
    path = tmp_path / "xrdhover"
    path.write_text("#!/bin/sh\n", encoding="utf-8")
    path.chmod(0o755)
    return path
