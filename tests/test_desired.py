"""Desired-state snapshots and the run loop that adopts them."""

from __future__ import annotations

import signal
from pathlib import Path

import pytest

from helpers import dump_controller
from tckestrel.desired import DesiredError, load_desired, publish_snapshot
from tckestrel.log import configure
from tckestrel.run import run_command


MATRIX = "source,T1_US_FNAL\nT2_CH_CERN,0.1\n"


def test_publish_and_load_round_trip(tmp_path: Path) -> None:
    publish_snapshot(
        tmp_path,
        matrix_text=MATRIX,
        state="running",
        reason="afternoon",
        stamp="2026-12-03T161200Z",
    )
    loaded = load_desired(tmp_path, target_rate_gbps=0.1)
    assert loaded.name == "2026-12-03T161200Z"
    assert loaded.state == "running"
    assert loaded.reason == "afternoon"
    assert [(cell.source, cell.dest, cell.rate_gbps) for cell in loaded.cells] == [
        ("T2_CH_CERN", "T1_US_FNAL", 0.1)
    ]


def test_blank_reason_and_bad_state_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(DesiredError, match="reason is empty"):
        publish_snapshot(
            tmp_path,
            matrix_text=MATRIX,
            state="paused",
            reason="  ",
            stamp="2026-12-03T161200Z",
        )
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "control.yaml").write_text(
        "state: sideways\nreason: no\n",
        encoding="utf-8",
    )
    (tmp_path / "latest").symlink_to(snapshot.name)
    with pytest.raises(DesiredError, match="state must be"):
        load_desired(tmp_path, target_rate_gbps=0.1)


def test_load_rejects_a_list_state(tmp_path: Path) -> None:
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "control.yaml").write_text("state: []\nreason: hold\n", encoding="utf-8")
    (tmp_path / "latest").symlink_to(snapshot.name)
    with pytest.raises(DesiredError, match="state must be"):
        load_desired(tmp_path, target_rate_gbps=0.1)


def test_publish_rejects_a_list_state(tmp_path: Path) -> None:
    with pytest.raises(DesiredError, match="state must be"):
        publish_snapshot(
            tmp_path,
            matrix_text=MATRIX,
            state=[],  # type: ignore[arg-type]
            reason="hold",
            stamp="2026-12-03T161400Z",
        )


def test_invalid_utf8_control_is_rejected(tmp_path: Path) -> None:
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "control.yaml").write_bytes(b"\xff")
    (tmp_path / "latest").symlink_to(snapshot.name)
    with pytest.raises(DesiredError, match="control.yaml"):
        load_desired(tmp_path, target_rate_gbps=0)


def test_invalid_utf8_matrix_is_rejected(tmp_path: Path) -> None:
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_bytes(b"\xff")
    (snapshot / "control.yaml").write_text(
        "state: paused\nreason: hold\n",
        encoding="utf-8",
    )
    (tmp_path / "latest").symlink_to(snapshot.name)
    with pytest.raises(DesiredError, match="matrix.csv"):
        load_desired(tmp_path, target_rate_gbps=0)


def test_an_unreadable_control_file_is_rejected(tmp_path: Path) -> None:
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    control = snapshot / "control.yaml"
    control.write_text("state: paused\nreason: hold\n", encoding="utf-8")
    (tmp_path / "latest").symlink_to(snapshot.name)
    control.chmod(0)
    try:
        with pytest.raises(DesiredError, match="control.yaml"):
            load_desired(tmp_path, target_rate_gbps=0)
    finally:
        control.chmod(0o644)


def test_a_rate_that_is_not_a_multiple_is_rejected(tmp_path: Path) -> None:
    publish_snapshot(
        tmp_path,
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.15\n",
        state="running",
        reason="bad rate",
        stamp="2026-12-03T161200Z",
    )
    with pytest.raises(DesiredError, match="0.15"):
        load_desired(tmp_path, target_rate_gbps=0.1)
    load_desired(tmp_path, target_rate_gbps=0)


def test_next_pass_adopts_a_new_snapshot_and_keeps_a_bad_one(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    configure("INFO")
    desired = tmp_path / "desired"
    publish_snapshot(
        desired,
        matrix_text=MATRIX,
        state="paused",
        reason="first",
        stamp="2026-12-03T120000Z",
    )
    seen: list[str] = []

    def one_pass(*args: object, **kwargs: object) -> None:
        seen.append(kwargs["desired"].name)

    def sleep(seconds: float) -> None:
        if len(seen) == 1:
            publish_snapshot(
                desired,
                matrix_text=MATRIX,
                state="paused",
                reason="second",
                stamp="2026-12-03T120100Z",
            )
            return
        if len(seen) == 2:
            bad = desired / "2026-12-03T120200Z"
            bad.mkdir()
            (bad / "matrix.csv").write_text("not,a,matrix\n", encoding="utf-8")
            (bad / "control.yaml").write_text(
                "state: paused\nreason: broken\n",
                encoding="utf-8",
            )
            pending = desired / "latest.new"
            pending.symlink_to(bad.name)
            pending.replace(desired / "latest")
            return
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "one_link.csv",
        filelists_dir=fixtures_dir / "campaign",
        submit={"prom_path": str(tmp_path / "prom")},
        loop={"desired_dir": str(desired)},
    )
    code = run_command(
        str(yaml_path),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=sleep,
        clock=lambda: 0.0,
    )
    assert code == 0
    assert seen == [
        "2026-12-03T120000Z",
        "2026-12-03T120100Z",
        "2026-12-03T120100Z",
    ]
    assert "WARNING tckestrel.run: desired state rejected:" in capsys.readouterr().err


def test_first_unreadable_snapshot_exits_2(
    tmp_path: Path,
    fixtures_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure("INFO")
    desired = tmp_path / "desired"
    snapshot = desired / "2026-12-03T120000Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "control.yaml").write_bytes(b"\xff")
    (desired / "latest").symlink_to(snapshot.name)
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    code = run_command(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=fixtures_dir / "one_link.csv",
                filelists_dir=fixtures_dir / "campaign",
                submit={"prom_path": str(tmp_path / "prom")},
                loop={"desired_dir": str(desired)},
            )
        ),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: None,
        clock=lambda: 0.0,
    )
    assert code == 2
    assert "ERROR tckestrel.run: desired state rejected:" in capsys.readouterr().err


def test_a_later_unreadable_snapshot_keeps_the_adopted_one(
    tmp_path: Path,
    fixtures_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure("INFO")
    desired = tmp_path / "desired"
    publish_snapshot(
        desired,
        matrix_text=MATRIX,
        state="paused",
        reason="first",
        stamp="2026-12-03T120000Z",
    )
    seen: list[str] = []

    def one_pass(*args: object, **kwargs: object) -> None:
        seen.append(kwargs["desired"].name)

    def sleep(seconds: float) -> None:
        if len(seen) == 1:
            bad = desired / "2026-12-03T120100Z"
            bad.mkdir()
            (bad / "matrix.csv").write_text(MATRIX, encoding="utf-8")
            (bad / "control.yaml").write_bytes(b"\xff")
            pending = desired / "latest.new"
            pending.symlink_to(bad.name)
            pending.replace(desired / "latest")
            return
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=fixtures_dir / "one_link.csv",
                filelists_dir=fixtures_dir / "campaign",
                submit={"prom_path": str(tmp_path / "prom")},
                loop={"desired_dir": str(desired)},
            )
        ),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=sleep,
        clock=lambda: 0.0,
    )
    assert code == 0
    assert seen == ["2026-12-03T120000Z", "2026-12-03T120000Z"]
    assert "WARNING tckestrel.run: desired state rejected:" in capsys.readouterr().err
