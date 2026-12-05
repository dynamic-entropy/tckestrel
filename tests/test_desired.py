"""Desired-state snapshots and the run loop that adopts them."""

from __future__ import annotations

import signal
from pathlib import Path

import pytest
import yaml

from helpers import dump_controller, snapshot_controller
from tckestrel.config import load_config
from tckestrel.desired import DesiredError, load_desired, publish_snapshot
from tckestrel.log import configure
from tckestrel.run import run_command


MATRIX = "source,T1_US_FNAL\nT2_CH_CERN,0.1\n"


def _bootstrap(tmp_path: Path, *, desired: Path, target_rate: float = 0.1) -> Path:
    lists = tmp_path / "lists"
    lists.mkdir(exist_ok=True)
    (tmp_path / "startup.csv").write_text(MATRIX, encoding="utf-8")
    return dump_controller(
        tmp_path / "boot.yaml",
        matrix=tmp_path / "startup.csv",
        filelists_dir=lists,
        plan={"target_rate_gbps": target_rate},
        submit={"prom_path": str(tmp_path / "prom")},
        loop={"desired_dir": str(desired)},
    )


def _publish(
    boot: Path,
    desired: Path,
    *,
    matrix_text: str = MATRIX,
    state: str = "running",
    reason: str = "afternoon",
    stamp: str = "2026-12-03T161200Z",
    plan: dict | None = None,
    matrix: str = "matrix.csv",
) -> None:
    publish_snapshot(
        desired,
        matrix_text=matrix_text,
        controller_text=snapshot_controller(
            boot, state=state, reason=reason, plan=plan, matrix=matrix
        ),
        stamp=stamp,
    )


def test_publish_and_load_round_trip(tmp_path: Path) -> None:
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired)
    loaded = load_desired(desired, load_config(boot))
    assert loaded.name == "2026-12-03T161200Z"
    assert loaded.state == "running"
    assert loaded.reason == "afternoon"
    assert [(cell.source, cell.dest, cell.rate_gbps) for cell in loaded.cells] == [
        ("T2_CH_CERN", "T1_US_FNAL", 0.1)
    ]
    assert loaded.config is not None
    assert loaded.config.matrix == (desired / loaded.name / "matrix.csv").resolve()
    assert loaded.config.filelists_dir == load_config(boot).filelists_dir
    assert loaded.config.source_path == load_config(boot).source_path


def test_blank_reason_and_bad_state_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(DesiredError, match="reason is empty"):
        publish_snapshot(
            tmp_path,
            matrix_text=MATRIX,
            controller_text="state: paused\nreason: '  '\n",
            stamp="2026-12-03T161200Z",
        )
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "controller.yaml").write_text(
        "state: sideways\nreason: no\n",
        encoding="utf-8",
    )
    (tmp_path / "latest").symlink_to(snapshot.name)
    boot = _bootstrap(tmp_path, desired=tmp_path)
    with pytest.raises(DesiredError, match="state must be"):
        load_desired(tmp_path, load_config(boot))


def test_load_rejects_a_list_state(tmp_path: Path) -> None:
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "controller.yaml").write_text(
        "state: []\nreason: hold\n", encoding="utf-8"
    )
    (tmp_path / "latest").symlink_to(snapshot.name)
    boot = _bootstrap(tmp_path, desired=tmp_path)
    with pytest.raises(DesiredError, match="state must be"):
        load_desired(tmp_path, load_config(boot))


def test_publish_rejects_a_list_state(tmp_path: Path) -> None:
    with pytest.raises(DesiredError, match="state must be"):
        publish_snapshot(
            tmp_path,
            matrix_text=MATRIX,
            controller_text=yaml.safe_dump({"state": [], "reason": "hold"}),
            stamp="2026-12-03T161400Z",
        )


def test_invalid_utf8_controller_is_rejected(tmp_path: Path) -> None:
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "controller.yaml").write_bytes(b"\xff")
    (tmp_path / "latest").symlink_to(snapshot.name)
    boot = _bootstrap(tmp_path, desired=tmp_path)
    with pytest.raises(DesiredError, match="controller.yaml"):
        load_desired(tmp_path, load_config(boot))


def test_invalid_utf8_matrix_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, state="paused", reason="hold")
    matrix = desired / "2026-12-03T161200Z" / "matrix.csv"
    matrix.write_bytes(b"\xff")
    with pytest.raises(DesiredError, match="matrix.csv"):
        load_desired(desired, load_config(boot))


def test_an_unreadable_controller_file_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, state="paused", reason="hold")
    controller = desired / "2026-12-03T161200Z" / "controller.yaml"
    controller.chmod(0)
    try:
        with pytest.raises(DesiredError, match="controller.yaml"):
            load_desired(desired, load_config(boot))
    finally:
        controller.chmod(0o644)


def test_a_rate_that_is_not_a_multiple_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(
        boot,
        desired,
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.15\n",
        reason="bad rate",
    )
    with pytest.raises(DesiredError, match="0.15"):
        load_desired(desired, load_config(boot))
    _publish(
        boot,
        desired,
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.15\n",
        reason="uncapped",
        stamp="2026-12-03T161201Z",
        plan={"target_rate_gbps": 0},
    )
    loaded = load_desired(desired, load_config(boot))
    assert loaded.config is not None
    assert loaded.config.plan.target_rate_gbps == 0


def test_a_non_finite_rate_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(
        boot,
        desired,
        reason="not a rate",
        plan={"target_rate_gbps": float("nan")},
    )
    with pytest.raises(DesiredError, match="finite"):
        load_desired(desired, load_config(boot))


def test_a_changed_schedd_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    raw = yaml.safe_load(snapshot_controller(boot, state="running", reason="move"))
    raw["submit"]["condor_schedd"] = "other.cern.ch"
    publish_snapshot(
        desired,
        matrix_text=MATRIX,
        controller_text=yaml.safe_dump(raw),
        stamp="2026-12-03T161200Z",
    )
    with pytest.raises(DesiredError, match="condor_schedd"):
        load_desired(desired, load_config(boot))


def test_matrix_must_name_the_sibling_file(tmp_path: Path) -> None:
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, matrix="cern_fnal.csv")
    with pytest.raises(DesiredError, match="matrix.csv"):
        load_desired(desired, load_config(boot))


def test_relative_filelists_dir_resolves_like_the_process_file(tmp_path: Path) -> None:
    lists = tmp_path / "lists"
    lists.mkdir()
    desired = tmp_path / "desired"
    (tmp_path / "startup.csv").write_text(MATRIX, encoding="utf-8")
    boot = dump_controller(
        tmp_path / "boot.yaml",
        matrix=tmp_path / "startup.csv",
        filelists_dir=Path("lists"),
        plan={"target_rate_gbps": 0.1},
        submit={"prom_path": str(tmp_path / "prom")},
        loop={"desired_dir": str(desired)},
    )
    _publish(boot, desired)
    loaded = load_desired(desired, load_config(boot))
    assert loaded.config is not None
    assert loaded.config.filelists_dir == load_config(boot).filelists_dir


def test_next_pass_adopts_a_new_snapshot_and_keeps_a_bad_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    configure("INFO")
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, state="paused", reason="first", stamp="2026-12-03T120000Z")
    seen: list[str] = []

    def one_pass(*args: object, **kwargs: object) -> None:
        seen.append(kwargs["desired"].name)

    def sleep(seconds: float) -> None:
        if len(seen) == 1:
            _publish(
                boot,
                desired,
                state="paused",
                reason="second",
                stamp="2026-12-03T120100Z",
            )
            return
        if len(seen) == 2:
            bad = desired / "2026-12-03T120200Z"
            bad.mkdir()
            (bad / "matrix.csv").write_text("not,a,matrix\n", encoding="utf-8")
            (bad / "controller.yaml").write_bytes(b"\xff")
            pending = desired / "latest.new"
            pending.symlink_to(bad.name)
            pending.replace(desired / "latest")
            return
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(boot),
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
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure("INFO")
    desired = tmp_path / "desired"
    snapshot = desired / "2026-12-03T120000Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "controller.yaml").write_bytes(b"\xff")
    (desired / "latest").symlink_to(snapshot.name)
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    code = run_command(
        str(_bootstrap(tmp_path, desired=desired)),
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
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure("INFO")
    desired = tmp_path / "desired"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, state="paused", reason="first", stamp="2026-12-03T120000Z")
    seen: list[str] = []

    def one_pass(*args: object, **kwargs: object) -> None:
        seen.append(kwargs["desired"].name)

    def sleep(seconds: float) -> None:
        if len(seen) == 1:
            bad = desired / "2026-12-03T120100Z"
            bad.mkdir()
            (bad / "matrix.csv").write_text(MATRIX, encoding="utf-8")
            (bad / "controller.yaml").write_bytes(b"\xff")
            pending = desired / "latest.new"
            pending.symlink_to(bad.name)
            pending.replace(desired / "latest")
            return
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(boot),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=sleep,
        clock=lambda: 0.0,
    )
    assert code == 0
    assert seen == ["2026-12-03T120000Z", "2026-12-03T120000Z"]
    assert "WARNING tckestrel.run: desired state rejected:" in capsys.readouterr().err
