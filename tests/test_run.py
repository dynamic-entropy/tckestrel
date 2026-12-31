import csv
import json
import shutil
import signal
from pathlib import Path

from helpers import dump_controller, set_x509_proxy, snapshot_controller
from tckestrel.payload import Payload
from tckestrel.rucio_backend import MappingBackend
from tckestrel.run import run_command
from tckestrel.scheduler import JobRecord, JobSpec, SubmitResult


class _Backend:
    def __init__(self, jobs: list[JobRecord] | None = None) -> None:
        self.removed: list[str] = []
        self.campaign_removes: list[tuple[str, str | None, str | None]] = []
        self.submitted: list[object] = []
        self.jobs = list(jobs or [])

    def query(self, campaign_id: str) -> list[JobRecord]:
        return list(self.jobs)

    def history(self, campaign_id: str) -> list[JobRecord]:
        return []

    def remove_jobs(self, ids: list[str]) -> int:
        self.removed.extend(ids)
        gone = set(ids)
        self.jobs = [job for job in self.jobs if job.id not in gone]
        return len(ids)

    def remove(
        self,
        campaign_id: str,
        source: str | None = None,
        dest: str | None = None,
    ) -> int:
        self.campaign_removes.append((campaign_id, source, dest))
        return 1

    def submit_many(self, specs: list[object]) -> list[SubmitResult]:
        results: list[SubmitResult] = []
        for index, spec in enumerate(specs):
            self.submitted.append(spec)
            results.append(SubmitResult(id=f"1.{index}"))
        return results


def _rendered(source: str, dest: str, index: int) -> object:
    from types import SimpleNamespace

    return SimpleNamespace(
        spec=JobSpec(
            executable=Path("run_xrdhover.sh"),
            job_dir=Path("slot") / str(index),
            dest=dest,
            source=source,
            campaign_id="x",
            run_id=f"{source}__{dest}",
            job_id=str(index),
            proc_index=index,
            max_wall_time_mins=134,
        )
    )


def _writable_one_link(tmp_path: Path, fixtures_dir: Path) -> Path:
    """Copy the fixture lists so a submit does not write into tests/fixtures."""
    shutil.copytree(fixtures_dir / "prepare", tmp_path / "prepare")
    return dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="test-onelink",
        matrix=fixtures_dir / "one_link.csv",
        plan={"read_size_bytes": 8_000_000, "max_session_bytes": 32_000_000},
    )


def _pfn_backend() -> MappingBackend:
    return MappingBackend(
        lambda rse, lfns: {
            lfn: f"root://eoscms.cern.ch:1094//eos/cms{lfn}" for lfn in lfns
        }
    )


def test_run_once_holds_the_list_lock_through_submit(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: object
) -> None:
    from contextlib import contextmanager

    held = {"depth": 0}
    real_lock = __import__("tckestrel.run", fromlist=["_prepare_lock"])._prepare_lock

    @contextmanager
    def counting(filelists_dir):
        held["depth"] += 1
        try:
            with real_lock(filelists_dir):
                yield
        finally:
            held["depth"] -= 1

    def submit(config, **kwargs):
        assert held["depth"] == 1
        return []

    monkeypatch.setattr("tckestrel.run._prepare_lock", counting)
    monkeypatch.setattr("tckestrel.run._ensure_file_lists", lambda config: None)
    monkeypatch.setattr("tckestrel.run.submit_plan", submit)
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    set_x509_proxy(tmp_path, monkeypatch)
    code = run_command(
        str(_writable_one_link(tmp_path, fixtures_dir)),
        run_once=True,
        dry_run=False,
        validate=False,
    )
    assert code == 0
    assert held["depth"] == 0


def test_the_loop_does_not_hold_the_list_lock_around_a_pass(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: object
) -> None:
    from contextlib import contextmanager

    from helpers import publish_snapshot

    held = {"depth": 0}
    real_lock = __import__("tckestrel.run", fromlist=["_prepare_lock"])._prepare_lock

    @contextmanager
    def counting(filelists_dir):
        held["depth"] += 1
        try:
            with real_lock(filelists_dir):
                yield
        finally:
            held["depth"] -= 1

    def one_pass(*args: object, **kwargs: object) -> None:
        assert held["depth"] == 0
        signal.raise_signal(signal.SIGTERM)

    desired = tmp_path / "controlroom"
    lists = tmp_path / "prepare"
    lists.mkdir()
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "one_link.csv",
        submit={"prom_path": str(tmp_path / "prom")},
    )
    publish_snapshot(
        desired,
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.1\n",
        controller_text=snapshot_controller(yaml_path, state="paused", reason="hold"),
        stamp="2026-12-03T120000Z",
    )
    monkeypatch.setattr("tckestrel.run._prepare_lock", counting)
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(yaml_path),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: None,
        clock=lambda: 0.0,
    )
    assert code == 0


def test_static_loop_locks_startup_prepare_and_releases_before_the_pass(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: object
) -> None:
    from contextlib import contextmanager

    held = {"depth": 0}
    real_lock = __import__("tckestrel.run", fromlist=["_prepare_lock"])._prepare_lock
    real_build = __import__("tckestrel.run", fromlist=["build_plan"]).build_plan

    @contextmanager
    def counting(filelists_dir):
        held["depth"] += 1
        try:
            with real_lock(filelists_dir):
                yield
        finally:
            held["depth"] -= 1

    def tracking_build(config):
        assert held["depth"] == 1
        return real_build(config)

    def one_pass(*args: object, **kwargs: object) -> None:
        assert held["depth"] == 0
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run._prepare_lock", counting)
    monkeypatch.setattr("tckestrel.run.build_plan", tracking_build)
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(_writable_one_link(tmp_path, fixtures_dir)),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: None,
        clock=lambda: 0.0,
    )
    assert code == 0
    assert held["depth"] == 0


def test_static_pass_submits_the_plan_read_in_that_pass(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: object
) -> None:
    from dataclasses import replace

    config = load_config(str(_writable_one_link(tmp_path, fixtures_dir)))
    fresh = build_plan(config)
    stale = [replace(fresh[0], n_jobs=99, file_slices=())]
    seen: dict[str, object] = {}

    def tick(config, cells, *args, **kwargs):
        seen["n_jobs"] = cells[0].n_jobs
        seen["slices"] = cells[0].file_slices
        return TickResult(actions=[], live_jobs=[])

    monkeypatch.setattr("tckestrel.run.run_tick", tick)
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    _one_pass(config, stale, _Backend(), validate=False, clock=lambda: 0.0)
    assert seen["n_jobs"] == fresh[0].n_jobs
    assert seen["slices"] == fresh[0].file_slices


def test_run_once_submits_and_does_not_sleep(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: object
) -> None:
    slept: list[float] = []
    monkeypatch.setattr("tckestrel.resolve.default_backend", _pfn_backend)
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
        lambda config, arch=None: Payload(
            path=_binary(tmp_path), version="0.6.1", arch=arch, fetched=False
        ),
    )
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    monkeypatch.setattr("tckestrel.run._ensure_file_lists", lambda config: None)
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
    monkeypatch.setattr("tckestrel.resolve.default_backend", _pfn_backend)
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
        lambda config, arch=None: Payload(
            path=_binary(tmp_path), version="0.6.1", arch=arch, fetched=False
        ),
    )

    def fail_open(config: object) -> object:
        raise AssertionError("dry-run contacted the schedd")

    monkeypatch.setattr("tckestrel.run.open_backend", fail_open)
    monkeypatch.setattr("tckestrel.run._ensure_file_lists", lambda config: None)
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


import pytest

from tckestrel.config import load_config
from tckestrel.controller import CellAction
from tckestrel.log import configure
from tckestrel.plan import build_plan
from tckestrel.run import TickResult, _one_pass


def test_one_pass_logs_each_cell_and_warns_on_metrics(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    configure("INFO")
    action = CellAction(
        source="T2_CH_CERN",
        dest="T1_US_FNAL",
        run_id="T2_CH_CERN__T1_US_FNAL",
        target_gbps=0.1,
        n_target=1,
        n_idle=0,
        n_running=0,
        n_held=0,
        n_inflight=0,
        achieved_gbps=0.0,
        credited_gbps=0.0,
        submit_n=0,
        job_indexes=(),
        remove=(),
        stop_reason="",
        reason="at target",
    )
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[action], live_jobs=[]),
    )

    def fail_metrics(*args: object, **kwargs: object) -> None:
        raise OSError("read-only")

    monkeypatch.setattr("tckestrel.run.write_tick_metrics", fail_metrics)
    config = load_config(str(_writable_one_link(tmp_path, fixtures_dir)))
    _one_pass(config, build_plan(config), _Backend(), validate=False, clock=lambda: 0.0)
    err = capsys.readouterr().err
    assert (
        "INFO tckestrel.run: T2_CH_CERN  T1_US_FNAL  inflight=0 jobs  "
        "idle=0 jobs  running=0 jobs  held=0 jobs  target=0.1 Gbps  "
        "achieved=0 Gbps  credited=0 Gbps  submit=0 jobs  remove=0 jobs  "
        "reason=at target"
    ) in err
    assert err.count("INFO tckestrel.run:") == 1
    assert "WARNING tckestrel.run: metrics: read-only" in err


def test_one_pass_logs_metrics_paths(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    configure("INFO")
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "tckestrel.prom", tmp_path / "tckestrel_loop_camp.prom"),
    )
    config = load_config(str(_writable_one_link(tmp_path, fixtures_dir)))
    _one_pass(config, build_plan(config), _Backend(), validate=False, clock=lambda: 0.0)
    err = capsys.readouterr().err
    assert f"INFO tckestrel.run: metrics {tmp_path / 'tckestrel.prom'}" in err
    assert f"INFO tckestrel.run: metrics {tmp_path / 'tckestrel_loop_camp.prom'}" in err
    assert "INFO tckestrel.run: no cells" in err


def test_pass_sleeps_sixty_seconds(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    monkeypatch.setattr("tckestrel.run._one_pass", lambda *args, **kwargs: None)
    code = run_command(
        str(_loop_yaml(tmp_path, fixtures_dir)),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=sleep,
        clock=lambda: 0.0,
    )
    assert code == 0
    assert slept == [60.0]


def test_a_long_pass_still_sleeps_sixty_seconds(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    slept: list[float] = []
    calls = {"n": 0}

    def one_pass(*args: object, **kwargs: object) -> None:
        calls["n"] += 1
        if calls["n"] == 2:
            signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(_loop_yaml(tmp_path, fixtures_dir)),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: slept.append(seconds),
        clock=lambda: 0.0,
    )
    assert code == 0
    assert calls["n"] == 2
    assert slept == [60.0]


def test_run_once_starts_from_the_seed(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
        lambda config, arch=None: Payload(
            path=_binary(tmp_path), version="0.6.1", arch=arch, fetched=False
        ),
    )
    monkeypatch.setattr("tckestrel.resolve.default_backend", _pfn_backend)
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    monkeypatch.setattr("tckestrel.run._ensure_file_lists", lambda config: None)
    set_x509_proxy(tmp_path, monkeypatch)
    shutil.copytree(fixtures_dir / "prepare", tmp_path / "prepare")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="test-onelink",
        matrix=fixtures_dir / "one_link.csv",
        plan={"read_size_bytes": 8_000_000, "max_session_bytes": 32_000_000},
    )
    code = run_command(
        str(yaml_path),
        run_once=True,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: None,
    )
    assert code == 0
    assert (tmp_path / "controlroom" / "latest").is_symlink()


def test_a_paused_snapshot_applies_when_links_csv_is_missing(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from helpers import publish_snapshot

    desired = tmp_path / "controlroom"
    lists = tmp_path / "prepare"
    lists.mkdir()
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "one_link.csv",
        submit={"prom_path": str(tmp_path / "prom")},
    )
    publish_snapshot(
        desired,
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.1\n",
        controller_text=snapshot_controller(yaml_path, state="paused", reason="hold"),
        stamp="2026-12-03T120000Z",
    )
    seen: list[str] = []

    def one_pass(*args: object, **kwargs: object) -> None:
        seen.append(kwargs["desired"].state)
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(yaml_path),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: None,
        clock=lambda: 0.0,
    )
    assert code == 0
    assert seen == ["paused"]


def test_run_once_paused_does_not_prepare_or_submit(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from helpers import publish_snapshot

    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "one_link.csv",
        submit={"prom_path": str(tmp_path / "prom")},
    )
    publish_snapshot(
        tmp_path / "controlroom",
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.1\n",
        controller_text=snapshot_controller(yaml_path, state="paused", reason="hold"),
        stamp="2026-12-05T120000Z",
    )

    def explode(*args: object, **kwargs: object) -> None:
        raise AssertionError("prepared or submitted")

    monkeypatch.setattr("tckestrel.run._prepare_plan", explode)
    monkeypatch.setattr("tckestrel.run.submit_plan", explode)
    monkeypatch.setattr("tckestrel.run.open_backend", explode)
    code = run_command(
        str(yaml_path),
        run_once=True,
        dry_run=True,
        validate=False,
    )
    assert code == 0
    assert not (tmp_path / "prepare").exists()


def test_run_once_stopped_removes_the_campaign(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from helpers import publish_snapshot

    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="camp",
        matrix=fixtures_dir / "one_link.csv",
        submit={"prom_path": str(tmp_path / "prom")},
    )
    publish_snapshot(
        tmp_path / "controlroom",
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.1\n",
        controller_text=snapshot_controller(yaml_path, state="stopped", reason="drain"),
        stamp="2026-12-05T120000Z",
    )
    backend = _Backend()

    def explode(*args: object, **kwargs: object) -> None:
        raise AssertionError("prepared or submitted")

    monkeypatch.setattr("tckestrel.run._prepare_plan", explode)
    monkeypatch.setattr("tckestrel.run.submit_plan", explode)
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: backend)
    code = run_command(
        str(yaml_path),
        run_once=True,
        dry_run=False,
        validate=False,
    )
    assert code == 0
    assert backend.campaign_removes == [("camp", None, None)]
    assert backend.submitted == []


def test_run_once_stopped_dry_run_does_not_contact_the_schedd(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from helpers import publish_snapshot

    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "one_link.csv",
        submit={"prom_path": str(tmp_path / "prom")},
    )
    publish_snapshot(
        tmp_path / "controlroom",
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.1\n",
        controller_text=snapshot_controller(yaml_path, state="stopped", reason="drain"),
        stamp="2026-12-05T120000Z",
    )

    def explode(*args: object, **kwargs: object) -> None:
        raise AssertionError("contacted the schedd")

    monkeypatch.setattr("tckestrel.run.open_backend", explode)
    monkeypatch.setattr("tckestrel.run._prepare_plan", explode)
    code = run_command(
        str(yaml_path),
        run_once=True,
        dry_run=True,
        validate=False,
    )
    assert code == 0


def test_run_once_without_lists_needs_the_database(
    tmp_path: Path, fixtures_dir: Path, monkeypatch
) -> None:
    for name in (
        "TCKESTREL_RUCIO_DB_USER",
        "TCKESTREL_RUCIO_DB_PASSWORD",
        "TCKESTREL_RUCIO_DB_DSN",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr("tckestrel.prepare.load_default_env", lambda path: None)
    lists = tmp_path / "prepare"
    lists.mkdir()
    code = run_command(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=fixtures_dir / "one_link.csv",
                submit={"prom_path": str(tmp_path / "prom")},
            )
        ),
        run_once=True,
        dry_run=True,
        validate=False,
    )
    assert code == 2
    assert not (lists / "links.csv").exists()


def test_first_desired_snapshot_failure_exits_2(
    tmp_path: Path,
    fixtures_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure("INFO")
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: _Backend())
    yaml_path = _loop_yaml(tmp_path, fixtures_dir)
    room = tmp_path / "controlroom"
    room.mkdir()
    (room / "latest").symlink_to("missing-stamp")
    code = run_command(
        str(yaml_path),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: None,
        clock=lambda: 0.0,
    )
    assert code == 2
    assert "latest must name a snapshot directory" in capsys.readouterr().err


def test_paused_pass_does_not_submit_or_remove(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    from tckestrel.desired import DesiredState

    backend = _Backend()
    config = load_config(str(_loop_yaml(tmp_path, fixtures_dir)))
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 0.0,
        desired=DesiredState(name="2026-12-03T120000Z", state="paused", reason="hold", cells=()),
    )
    assert backend.submitted == []
    assert backend.removed == []
    assert backend.campaign_removes == []


def test_stopped_then_paused_does_not_remove_again(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from helpers import publish_snapshot

    desired = tmp_path / "controlroom"
    matrix = "source,T1_US_FNAL\nT2_CH_CERN,0.1\n"
    yaml_path = _loop_yaml(
        tmp_path,
        fixtures_dir,
        campaign_id="camp",
    )
    publish_snapshot(
        desired,
        matrix_text=matrix,
        controller_text=snapshot_controller(yaml_path, state="stopped", reason="drain"),
        stamp="2026-12-03T120000Z",
    )
    backend = _Backend(
        [
            JobRecord(
                id="1.0",
                status="Running",
                dest="T1_US_FNAL",
                source="T2_CH_CERN",
                campaign_id="camp",
                run_id="T2_CH_CERN__T1_US_FNAL",
                job_id="T2_CH_CERN__T1_US_FNAL__0",
            )
        ]
    )
    sleeps = {"n": 0}

    def sleep(seconds: float) -> None:
        sleeps["n"] += 1
        if sleeps["n"] == 1:
            yaml_path.write_text(
                snapshot_controller(yaml_path, state="paused", reason="leave them"),
                encoding="utf-8",
            )
        if sleeps["n"] == 5:
            signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: backend)
    code = run_command(
        str(yaml_path),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=sleep,
        clock=lambda: 0.0,
    )
    assert code == 0
    # The pass that first sees the edit still runs the stopped version.
    assert backend.campaign_removes == [("camp", None, None)] * 2
    assert backend.submitted == []


def test_stopped_pass_removes_the_campaign(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    from tckestrel.desired import DesiredState

    job = JobRecord(
        id="1.0",
        status="Running",
        dest="T1_US_FNAL",
        source="T2_CH_CERN",
        campaign_id="camp",
        run_id="T2_CH_CERN__T1_US_FNAL",
        job_id="T2_CH_CERN__T1_US_FNAL__0",
    )
    backend = _Backend([job])
    config = load_config(str(_loop_yaml(tmp_path, fixtures_dir, campaign_id="camp")))
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 0.0,
        desired=DesiredState(name="2026-12-03T120000Z", state="stopped", reason="drain", cells=()),
    )
    assert backend.campaign_removes == [("camp", None, None)]
    assert backend.submitted == []


def test_stopped_pass_logs_the_cell_and_a_later_pass_does_not_remove(
    tmp_path: Path, fixtures_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel.desired import DesiredState
    from tckestrel.log import configure
    from tckestrel.matrix import Cell

    configure("INFO")
    job = JobRecord(
        id="10721245.0",
        status="Running",
        dest="T1_US_FNAL",
        source="T2_CH_CERN",
        campaign_id="camp",
        run_id="T2_CH_CERN__T1_US_FNAL",
        job_id="T2_CH_CERN__T1_US_FNAL__0",
    )
    backend = _Backend([job])
    config = load_config(str(_loop_yaml(tmp_path, fixtures_dir, campaign_id="camp")))
    desired = DesiredState(
        name="2026-12-06T175332Z",
        state="stopped",
        reason="end",
        cells=(Cell("T2_CH_CERN", "T1_US_FNAL", 10.0),),
    )
    _one_pass(config, [], backend, validate=False, clock=lambda: 0.0, desired=desired)
    backend.jobs = []
    _one_pass(config, [], backend, validate=False, clock=lambda: 0.0, desired=desired)
    err = capsys.readouterr().err
    assert (
        "T2_CH_CERN  T1_US_FNAL  inflight=1 jobs  idle=0 jobs  running=1 jobs  "
        "held=0 jobs  target=10 Gbps  achieved=0 Gbps  credited=0 Gbps  "
        "submit=0 jobs  remove=1 jobs  reason=stopped"
    ) in err
    assert (
        "T2_CH_CERN  T1_US_FNAL  inflight=0 jobs  idle=0 jobs  running=0 jobs  "
        "held=0 jobs  target=10 Gbps  achieved=0 Gbps  credited=0 Gbps  "
        "submit=0 jobs  remove=0 jobs  reason=stopped"
    ) in err
    assert backend.campaign_removes == [("camp", None, None)]
    assert backend.submitted == []


def test_stopped_pass_removes_when_the_queue_query_fails(
    tmp_path: Path, fixtures_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel.backends.condor import CondorError
    from tckestrel.desired import DesiredState
    from tckestrel.log import configure

    class _FailQuery(_Backend):
        def query(self, campaign_id: str) -> list[JobRecord]:
            raise CondorError("condor_q failed (1): collector")

    configure("INFO")
    backend = _FailQuery()
    config = load_config(str(_loop_yaml(tmp_path, fixtures_dir, campaign_id="camp")))
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 0.0,
        desired=DesiredState(name="2026-12-06T175332Z", state="stopped", reason="end", cells=()),
    )
    err = capsys.readouterr().err
    assert backend.campaign_removes == [("camp", None, None)]
    assert (
        "WARNING tckestrel.run: queue query failed (condor_q failed (1): collector); removed 1 jobs"
        in err
    )
    assert "reason=stopped" not in err


def test_stopped_pass_reports_the_remove_when_the_query_and_remove_fail(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    from tckestrel.backends.condor import CondorError
    from tckestrel.desired import DesiredState

    class _FailBoth(_Backend):
        def query(self, campaign_id: str) -> list[JobRecord]:
            raise CondorError("condor_q failed (1): collector")

        def remove(
            self,
            campaign_id: str,
            source: str | None = None,
            dest: str | None = None,
        ) -> int:
            self.campaign_removes.append((campaign_id, source, dest))
            raise CondorError("condor_rm failed (1): schedd")

    backend = _FailBoth()
    config = load_config(str(_loop_yaml(tmp_path, fixtures_dir, campaign_id="camp")))
    with pytest.raises(CondorError, match="condor_rm failed"):
        _one_pass(
            config,
            [],
            backend,
            validate=False,
            clock=lambda: 0.0,
            desired=DesiredState(name="2026-12-06T175332Z", state="stopped", reason="end", cells=()),
        )
    assert backend.campaign_removes == [("camp", None, None)]


def test_run_writes_file_lists_from_the_configuration(tmp_path: Path, monkeypatch) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    lists = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="from-config",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1},
    )

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            self.connection = connection
            self.progress = progress

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str):
            from tckestrel.replicas import FileRecord

            yield FileRecord(
                lfn="/store/mc/a.root",
                size_bytes=100_000_000_000,
                rse=rse,
            )

    class Conn:
        def close(self) -> None:
            return None

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr("tckestrel.run.submit_plan", lambda *args, **kwargs: [])
    code = run_command(str(yaml_path), run_once=True, dry_run=True, validate=False)
    job = lists / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    assert code == 0
    assert "/store/mc/a.root" in job.read_text(encoding="utf-8")


def test_run_removes_existing_lists_without_reading_them(tmp_path: Path, monkeypatch) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    lists = tmp_path / "prepare"
    directory = lists / "T2_CH_CERN__T1_US_FNAL"
    directory.mkdir(parents=True)
    old = directory / "job_0.csv"
    old.write_text(
        "lfn,bytes,rse\n/store/old.root,100000000000,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="from-config",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1},
    )
    opened_for_read: list[Path] = []
    real_open = Path.open

    def spy_open(self: Path, *args: object, **kwargs: object):
        mode = args[0] if args else kwargs.get("mode", "r")
        if self == old and "r" in str(mode):
            opened_for_read.append(self)
        return real_open(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", spy_open)

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            self.connection = connection

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str):
            from tckestrel.replicas import FileRecord

            yield FileRecord(lfn="/store/mc/a.root", size_bytes=100_000_000_000, rse=rse)

    class Conn:
        def close(self) -> None:
            return None

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    from tckestrel.run import _ensure_file_lists

    _ensure_file_lists(load_config(str(yaml_path)))
    assert opened_for_read == []
    text = real_open(directory / "job_0.csv", encoding="utf-8").read()
    assert "/store/mc/a.root" in text
    assert "/store/old.root" not in text


def test_ensure_file_lists_rebuilds_a_tier_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    lists = tmp_path / "prepare"
    directory = lists / "T2_CH_CERN__T1_US_FNAL"
    directory.mkdir(parents=True)
    (directory / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/AOD/keep.root,200,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    (lists / "links.csv").write_text(
        "source,dest,rate_gbps,rse,n_jobs,bytes_per_job,selected_bytes,"
        "target_bytes,shortfall,n_files,file_list,datasets\n"
        "T2_CH_CERN,T1_US_FNAL,0.1,T2_CH_CERN_Disk,1,200,200,200,false,1,"
        "T2_CH_CERN__T1_US_FNAL,AOD\n",
        encoding="utf-8",
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="from-config",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1},
        prepare={
            "datasets": [
                {
                    "src_expression": "*",
                    "dest_expression": "*",
                    "types": "PREMIX",
                }
            ]
        },
    )

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            self.connection = connection

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            from tckestrel.replicas import FileRecord

            yield FileRecord(
                lfn="/store/mc/PREMIX/a.root",
                size_bytes=100_000_000_000,
                rse=rse,
            )

    class Conn:
        def close(self) -> None:
            return None

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr(
        "tckestrel.prepare.load_selection",
        lambda config, rows, universe=None: {("T2_CH_CERN", "T1_US_FNAL"): ("PREMIX",)},
    )
    from tckestrel.run import _ensure_file_lists

    _ensure_file_lists(load_config(str(yaml_path)))
    text = (directory / "job_0.csv").read_text(encoding="utf-8")
    assert "/store/mc/PREMIX/a.root" in text
    assert "/store/mc/AOD/keep.root" not in text
    assert "PREMIX" in (lists / "links.csv").read_text(encoding="utf-8")


def test_a_full_refresh_is_due_once_an_hour() -> None:
    from tckestrel.controller import LoopState
    from tckestrel.run import PREPARE_INTERVAL_S, _refresh_due

    assert _refresh_due(LoopState(started_at=0.0), 1_000.0)
    state = LoopState(started_at=0.0, prepared_at=1_000.0)
    assert not _refresh_due(state, 1_000.0 + PREPARE_INTERVAL_S - 1)
    assert _refresh_due(state, 1_000.0 + PREPARE_INTERVAL_S)


def test_running_pass_leaves_complete_lists_until_the_hour(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel.controller import LoopState
    from tckestrel.desired import DesiredState
    from tckestrel.log import configure
    from tckestrel.matrix import Cell
    from tckestrel.run import TickResult, _one_pass, save_state, state_path

    configure("INFO")
    config = _running_home(tmp_path)
    _write_complete_list(tmp_path, "/store/mc/old.root")
    now = 10_000.0
    save_state(
        state_path(config),
        LoopState(
            started_at=0.0,
            prepared_at=now - 60,
        ),
    )

    def fail_refresh(*args: object, **kwargs: object) -> None:
        raise AssertionError("prepare ran inside the hour")

    monkeypatch.setattr("tckestrel.run._prepare_refresh", fail_refresh)
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    _one_pass(
        config,
        [],
        _Backend(),
        validate=False,
        clock=lambda: now,
        desired=_running_desired(),
    )
    text = (
        tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert "/store/mc/old.root" in text
    assert "refreshing file lists" not in capsys.readouterr().err


def test_running_pass_rewrites_lists_each_hour(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel.controller import LoopState
    from tckestrel.log import configure
    from tckestrel.replicas import FileRecord
    from tckestrel.run import TickResult, _one_pass, load_state, save_state, state_path

    configure("INFO")
    config = _running_home(tmp_path)
    _write_complete_list(tmp_path, "/store/mc/old.root")
    now = 20_000.0
    save_state(
        state_path(config),
        LoopState(started_at=0.0, prepared_at=now - 3600),
    )

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            yield FileRecord(
                lfn="/store/mc/fresh.root",
                size_bytes=100_000_000_000,
                rse=rse,
            )

    class Conn:
        def close(self) -> None:
            return None

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    _one_pass(
        config,
        [],
        _Backend(),
        validate=False,
        clock=lambda: now,
        desired=_running_desired(),
    )
    text = (
        tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert "/store/mc/fresh.root" in text
    assert "/store/mc/old.root" not in text
    assert "refreshing file lists" in capsys.readouterr().err
    saved = load_state(state_path(config), now)
    assert saved.prepared_at == now

    _write_complete_list(tmp_path, "/store/mc/hour.root")
    later = now + 3600
    _one_pass(
        config,
        [],
        _Backend(),
        validate=False,
        clock=lambda: later,
        desired=_running_desired(),
    )
    hour_text = (
        tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert "/store/mc/fresh.root" in hour_text
    assert "/store/mc/hour.root" not in hour_text
    assert "refreshing file lists" in capsys.readouterr().err
    assert load_state(state_path(config), later).prepared_at == later


def test_refresh_keeps_lists_when_the_catalog_is_short(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.controller import LoopState
    from tckestrel.replicas import FileRecord
    from tckestrel.run import TickResult, _one_pass, load_state, save_state, state_path

    config = _running_home(tmp_path)
    _write_complete_list(tmp_path, "/store/mc/keep.root")
    now = 5_000.0
    save_state(
        state_path(config),
        LoopState(started_at=0.0),
    )

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            yield FileRecord(lfn="/store/mc/tiny.root", size_bytes=1, rse=rse)

    class Conn:
        def close(self) -> None:
            return None

    calls = {"n": 0}

    def connect() -> Conn:
        calls["n"] += 1
        return Conn()

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", connect)
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    _one_pass(
        config,
        [],
        _Backend(),
        validate=False,
        clock=lambda: now,
        desired=_running_desired(),
    )
    text = (
        tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert "/store/mc/keep.root" in text
    saved = load_state(state_path(config), now)
    assert saved.prepared_at == now
    _one_pass(
        config,
        [],
        _Backend(),
        validate=False,
        clock=lambda: now,
        desired=_running_desired(),
    )
    assert calls["n"] == 1


def test_a_missing_disk_skips_that_source_and_leaves_prepare(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel.desired import DesiredState
    from tckestrel.log import configure
    from tckestrel.matrix import Cell
    from tckestrel.replicas import FileRecord, ReplicaError
    from tckestrel.run import TickResult, _one_pass

    configure("INFO")
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL\nT2_IN_TIFR,0.1\nT2_CH_CERN,0.1\n",
        encoding="utf-8",
    )
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
                submit={"prom_path": str(tmp_path / "prom")},
            )
        )
    )

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            if site == "T2_IN_TIFR":
                raise ReplicaError(f"no read-available disk RSE for {site}")
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            yield FileRecord(
                lfn="/store/mc/fresh.root",
                size_bytes=100_000_000_000,
                rse=rse,
            )

    class Conn:
        def close(self) -> None:
            return None

    calls = {"n": 0}

    def connect() -> Conn:
        calls["n"] += 1
        return Conn()

    seen: dict[str, list] = {}

    def tick(config, cells, *args, **kwargs):
        seen["cells"] = list(cells)
        return TickResult(actions=[], live_jobs=[])

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", connect)
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr("tckestrel.run.run_tick", tick)
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    _one_pass(
        config,
        [],
        _Backend(),
        validate=False,
        clock=lambda: 20_000.0,
        desired=DesiredState(
            name="2026-12-11T140000Z",
            state="running",
            reason="start",
            cells=(
                Cell("T2_IN_TIFR", "T1_US_FNAL", 0.1),
                Cell("T2_CH_CERN", "T1_US_FNAL", 0.1),
            ),
        ),
    )
    err = capsys.readouterr().err
    assert "Traceback" not in err
    assert err.count("connecting to the Rucio database") == 1
    assert (
        "no read-available disk RSE for T2_IN_TIFR; not reading from there" in err
    )
    assert calls["n"] == 1
    text = (
        tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert "/store/mc/fresh.root" in text
    assert not (tmp_path / "prepare" / "T2_IN_TIFR__T1_US_FNAL").exists()
    by_source = {cell.source: cell for cell in seen["cells"]}
    assert by_source["T2_IN_TIFR"].file_slices == ()
    assert by_source["T2_CH_CERN"].file_slices


def test_a_pass_reads_the_queue_while_holding_the_list_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    from tckestrel.controller import LoopState
    from tckestrel.run import TickResult, _one_pass, save_state, state_path

    config = _running_home(tmp_path)
    _write_complete_list(tmp_path, "/store/mc/old.root")
    now = 10_000.0
    save_state(
        state_path(config),
        LoopState(
            started_at=0.0,
            prepared_at=now - 60,
        ),
    )
    depth = {"n": 0}
    seen = {"depth": None}
    real_lock = __import__("tckestrel.run", fromlist=["_prepare_lock"])._prepare_lock

    @contextmanager
    def counting(home):
        depth["n"] += 1
        try:
            with real_lock(home):
                yield
        finally:
            depth["n"] -= 1

    class Watching(_Backend):
        def query(self, campaign_id: str) -> list[JobRecord]:
            seen["depth"] = depth["n"]
            return []

    monkeypatch.setattr("tckestrel.run._prepare_lock", counting)
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    _one_pass(
        config,
        [],
        Watching(),
        validate=False,
        clock=lambda: now,
        desired=_running_desired(),
    )
    assert seen["depth"] == 1


def test_refresh_does_not_assign_a_queued_jobs_lfn_to_another_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.replicas import FileRecord
    from tckestrel.run import TickResult, _one_pass
    from tckestrel.scheduler import JobRecord

    config = _running_home(tmp_path, rate_gbps=0.2)
    submitted = (
        tmp_path
        / "run"
        / "jobs"
        / "T2_CH_CERN__T1_US_FNAL"
        / "0"
        / "files_0.txt"
    )
    submitted.parent.mkdir(parents=True)
    submitted.write_text("/eos/cms/store/mc/held.root\n", encoding="utf-8")

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            for name in ("held.root", "a.root", "b.root"):
                yield FileRecord(
                    lfn=f"/store/mc/{name}",
                    size_bytes=122_500_000_000,
                    rse=rse,
                )

    class Conn:
        def close(self) -> None:
            return None

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    _one_pass(
        config,
        [],
        _Backend(
            [
                JobRecord(
                    id="1.0",
                    status="Running",
                    dest="T1_US_FNAL",
                    source="T2_CH_CERN",
                    campaign_id=config.campaign_id,
                    run_id="T2_CH_CERN__T1_US_FNAL",
                    job_id="T2_CH_CERN__T1_US_FNAL__0",
                )
            ]
        ),
        validate=False,
        clock=lambda: 1_000.0,
        desired=_running_desired(0.2),
    )
    directory = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL"
    lists = [
        (directory / "job_0.csv").read_text(encoding="utf-8"),
        (directory / "job_1.csv").read_text(encoding="utf-8"),
    ]
    assert all("held.root" not in text for text in lists)
    combined = "\n".join(lists)
    assert "/store/mc/a.root" in combined
    assert "/store/mc/b.root" in combined


def test_missing_submitted_list_is_removed_then_prepared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel.config import load_config
    from tckestrel.controller import LoopState
    from tckestrel.desired import DesiredState
    from tckestrel.log import configure
    from tckestrel.matrix import Cell
    from tckestrel.replicas import FileRecord
    from tckestrel.run import _one_pass, load_state, save_state, state_path

    configure("INFO")
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.2,0\nT2_US_UCSD,0,0.2\n",
        encoding="utf-8",
    )
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
                submit={"prom_path": str(tmp_path / "prom")},
            )
        )
    )
    _write_complete_list(tmp_path, "/store/mc/old.root")
    ucsd = tmp_path / "prepare" / "T2_US_UCSD__T1_DE_KIT"
    ucsd.mkdir(parents=True)
    (ucsd / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/held.root,100000000000,T2_US_UCSD_Disk\n",
        encoding="utf-8",
    )
    submitted = (
        tmp_path / "run" / "jobs" / "T2_US_UCSD__T1_DE_KIT" / "0" / "files_0.txt"
    )
    submitted.parent.mkdir(parents=True)
    submitted.write_text("/eos/cms/store/mc/held.root\n", encoding="utf-8")
    desired = DesiredState(
        name="2026-12-08T090000Z",
        state="running",
        reason="start",
        cells=(
            Cell("T2_CH_CERN", "T1_US_FNAL", 0.2),
            Cell("T2_US_UCSD", "T1_DE_KIT", 0.2),
        ),
    )

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return f"{site}_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            names = {
                "T2_CH_CERN_Disk": ("old.root", "next.root"),
                "T2_US_UCSD_Disk": ("held.root", "fresh.root"),
            }[rse]
            for name in names:
                # Index 1 of two 0.1 Gbps jobs runs 9800 s and needs 122.5 GB.
                yield FileRecord(
                    lfn=f"/store/mc/{name}",
                    size_bytes=122_500_000_000,
                    rse=rse,
                )

    class Conn:
        def close(self) -> None:
            return None

    submitted_indexes: list[tuple[str, str, int]] = []

    def record_submit(
        config: object,
        source: str,
        dest: str,
        **kwargs: object,
    ) -> object:
        index = int(kwargs["index"])
        submitted_indexes.append((source, dest, index))
        return _rendered(source, dest, index)

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr("tckestrel.run.ensure_payload", lambda config: object())
    monkeypatch.setattr("tckestrel.run.default_backend", lambda: object())
    monkeypatch.setattr("tckestrel.run.render_slot", record_submit)
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    save_state(
        state_path(config),
        LoopState(
            started_at=0.0,
            prepared_at=1_000.0,
            applied_target_rate_gbps=0.1,
        ),
    )
    backend = _Backend(
        [
            JobRecord(
                id="9.0",
                status="Running",
                dest="T1_US_FNAL",
                source="T2_CH_CERN",
                campaign_id=config.campaign_id,
                run_id="T2_CH_CERN__T1_US_FNAL",
                job_id="T2_CH_CERN__T1_US_FNAL__0",
            ),
            JobRecord(
                id="4.0",
                status="Running",
                dest="T1_DE_KIT",
                source="T2_US_UCSD",
                campaign_id=config.campaign_id,
                run_id="T2_US_UCSD__T1_DE_KIT",
                job_id="T2_US_UCSD__T1_DE_KIT__0",
            ),
        ]
    )
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=desired,
    )
    assert backend.removed == ["9.0"]
    cern = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL"
    assert "/store/mc/old.root" in (cern / "job_0.csv").read_text(encoding="utf-8")
    assert not (cern / "job_1.csv").exists()
    kit_lists = [
        (ucsd / "job_0.csv").read_text(encoding="utf-8"),
        (ucsd / "job_1.csv").read_text(encoding="utf-8"),
    ]
    assert "/store/mc/held.root" in kit_lists[0]
    assert all("held.root" not in text for text in kit_lists[1:])
    assert "/store/mc/fresh.root" in kit_lists[1]
    assert ("T2_CH_CERN", "T1_US_FNAL", 0) not in submitted_indexes
    assert ("T2_CH_CERN", "T1_US_FNAL", 1) not in submitted_indexes
    assert ("T2_US_UCSD", "T1_DE_KIT", 0) not in submitted_indexes
    assert ("T2_US_UCSD", "T1_DE_KIT", 1) in submitted_indexes
    assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"
    logged = capsys.readouterr().err
    assert "index 0 is in the queue and has no files_0.txt" in logged
    assert "removed T2_CH_CERN,T1_US_FNAL index 0" in logged
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=desired,
    )
    added = (cern / "job_1.csv").read_text(encoding="utf-8")
    assert "/store/mc/old.root" not in added
    assert "/store/mc/next.root" in added
    assert ("T2_CH_CERN", "T1_US_FNAL", 0) in submitted_indexes
    assert ("T2_CH_CERN", "T1_US_FNAL", 1) in submitted_indexes
    assert load_state(state_path(config), 1_000.0).pending_release == []


def test_unreadable_list_stays_when_the_remove_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.replicas import FileRecord
    from tckestrel.run import TickResult, _one_pass, load_state, state_path
    from tckestrel.scheduler import JobRecord, SchedulerError

    config = _running_home(tmp_path, rate_gbps=0.2)
    _write_complete_list(tmp_path, "/store/mc/old.root")

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            yield FileRecord(
                lfn="/store/mc/next.root",
                size_bytes=100_000_000_000,
                rse=rse,
            )

    class Conn:
        def close(self) -> None:
            return None

    class Stuck(_Backend):
        def remove_jobs(self, ids: list[str]) -> int:
            marked = set(ids)
            self.jobs = [
                JobRecord(
                    id=job.id,
                    status="Removed",
                    dest=job.dest,
                    source=job.source,
                    campaign_id=job.campaign_id,
                    run_id=job.run_id,
                    job_id=job.job_id,
                )
                if job.id in marked
                else job
                for job in self.jobs
            ]
            raise SchedulerError("schedd refused")

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    backend = Stuck(
        [
            JobRecord(
                id="9.0",
                status="Running",
                dest="T1_US_FNAL",
                source="T2_CH_CERN",
                campaign_id=config.campaign_id,
                run_id="T2_CH_CERN__T1_US_FNAL",
                job_id="T2_CH_CERN__T1_US_FNAL__0",
            )
        ]
    )
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=_running_desired(0.2),
    )
    cern = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL"
    assert "/store/mc/old.root" in (cern / "job_0.csv").read_text(encoding="utf-8")
    assert not (cern / "job_1.csv").exists()
    assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=_running_desired(0.2),
    )
    assert not (cern / "job_1.csv").exists()
    assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"


def test_a_short_remove_count_leaves_that_source_unprepared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.replicas import FileRecord
    from tckestrel.run import TickResult, _one_pass, load_state, state_path
    from tckestrel.scheduler import JobRecord

    config = _running_home(tmp_path, rate_gbps=0.2)
    _write_complete_list(tmp_path, "/store/mc/old.root")

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            yield FileRecord(
                lfn="/store/mc/next.root",
                size_bytes=100_000_000_000,
                rse=rse,
            )

    class Conn:
        def close(self) -> None:
            return None

    class Short(_Backend):
        def remove_jobs(self, ids: list[str]) -> int:
            self.removed.extend(ids)
            marked = set(ids)
            self.jobs = [
                JobRecord(
                    id=job.id,
                    status="Removed",
                    dest=job.dest,
                    source=job.source,
                    campaign_id=job.campaign_id,
                    run_id=job.run_id,
                    job_id=job.job_id,
                )
                if job.id in marked
                else job
                for job in self.jobs
            ]
            return 0

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    backend = Short(
        [
            JobRecord(
                id="9.0",
                status="Running",
                dest="T1_US_FNAL",
                source="T2_CH_CERN",
                campaign_id=config.campaign_id,
                run_id="T2_CH_CERN__T1_US_FNAL",
                job_id="T2_CH_CERN__T1_US_FNAL__0",
            )
        ]
    )
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=_running_desired(0.2),
    )
    cern = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL"
    assert "/store/mc/old.root" in (cern / "job_0.csv").read_text(encoding="utf-8")
    assert not (cern / "job_1.csv").exists()
    assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=_running_desired(0.2),
    )
    assert not (cern / "job_1.csv").exists()
    assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"


def test_pending_release_is_saved_before_the_next_queue_query(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.replicas import FileRecord
    from tckestrel.run import TickResult, _one_pass, load_state, state_path
    from tckestrel.scheduler import SchedulerError

    config = _running_home(tmp_path, rate_gbps=0.2)
    _write_complete_list(tmp_path, "/store/mc/old.root")

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            yield FileRecord(
                lfn="/store/mc/next.root",
                size_bytes=100_000_000_000,
                rse=rse,
            )

    class Conn:
        def close(self) -> None:
            return None

    class Keeps(_Backend):
        def remove_jobs(self, ids: list[str]) -> int:
            marked = set(ids)
            self.jobs = [
                JobRecord(
                    id=job.id,
                    status="Removed",
                    dest=job.dest,
                    source=job.source,
                    campaign_id=job.campaign_id,
                    run_id=job.run_id,
                    job_id=job.job_id,
                )
                if job.id in marked
                else job
                for job in self.jobs
            ]
            return len(ids)

    def fail_query(*args: object, **kwargs: object) -> TickResult:
        assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"
        raise SchedulerError("queue query failed")

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr("tckestrel.run.run_tick", fail_query)
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    backend = Keeps(
        [
            JobRecord(
                id="9.0",
                status="Running",
                dest="T1_US_FNAL",
                source="T2_CH_CERN",
                campaign_id=config.campaign_id,
                run_id="T2_CH_CERN__T1_US_FNAL",
                job_id="T2_CH_CERN__T1_US_FNAL__0",
            )
        ]
    )
    with pytest.raises(SchedulerError):
        _one_pass(
            config,
            [],
            backend,
            validate=False,
            clock=lambda: 1_000.0,
            desired=_running_desired(0.2),
        )
    assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"
    monkeypatch.setattr(
        "tckestrel.run.run_tick",
        lambda *args, **kwargs: TickResult(actions=[], live_jobs=[]),
    )
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=_running_desired(0.2),
    )
    cern = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL"
    assert not (cern / "job_1.csv").exists()
    assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"


def test_a_removed_job_blocks_its_index_until_it_leaves_the_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.controller import LoopState
    from tckestrel.replicas import FileRecord
    from tckestrel.run import _one_pass, load_state, save_state, state_path

    config = _running_home(tmp_path, rate_gbps=0.2)
    _write_complete_list(tmp_path, "/store/mc/old.root")
    desired = _running_desired(0.2)

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return "T2_CH_CERN_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            # Index 1 of two 0.1 Gbps jobs runs 9800 s and needs 122.5 GB.
            yield FileRecord(
                lfn="/store/mc/next.root",
                size_bytes=122_500_000_000,
                rse=rse,
            )

    class Conn:
        def close(self) -> None:
            return None

    class Keeps(_Backend):
        def remove_jobs(self, ids: list[str]) -> int:
            self.removed.extend(ids)
            marked = set(ids)
            kept: list[JobRecord] = []
            for job in self.jobs:
                if job.id not in marked:
                    kept.append(job)
                    continue
                kept.append(
                    JobRecord(
                        id=job.id,
                        status="Removed",
                        dest=job.dest,
                        source=job.source,
                        campaign_id=job.campaign_id,
                        run_id=job.run_id,
                        job_id=job.job_id,
                    )
                )
            self.jobs = kept
            return len(ids)

    submitted_indexes: list[int] = []

    def record_submit(
        config: object,
        source: str,
        dest: str,
        **kwargs: object,
    ) -> object:
        index = int(kwargs["index"])
        submitted_indexes.append(index)
        return _rendered(source, dest, index)

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr("tckestrel.run.ensure_payload", lambda config: object())
    monkeypatch.setattr("tckestrel.run.default_backend", lambda: object())
    monkeypatch.setattr("tckestrel.run.render_slot", record_submit)
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    save_state(
        state_path(config),
        LoopState(
            started_at=0.0,
            prepared_at=1_000.0,
            applied_target_rate_gbps=0.1,
        ),
    )
    backend = Keeps(
        [
            JobRecord(
                id="9.0",
                status="Running",
                dest="T1_US_FNAL",
                source="T2_CH_CERN",
                campaign_id=config.campaign_id,
                run_id="T2_CH_CERN__T1_US_FNAL",
                job_id="T2_CH_CERN__T1_US_FNAL__0",
            )
        ]
    )
    for _ in range(2):
        _one_pass(
            config,
            [],
            backend,
            validate=False,
            clock=lambda: 1_000.0,
            desired=desired,
        )
        cern = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL"
        assert not (cern / "job_1.csv").exists()
        assert submitted_indexes == []
        assert load_state(state_path(config), 1_000.0).pending_release[0].id == "9.0"
    backend.jobs.clear()
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=desired,
    )
    cern = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL"
    assert (cern / "job_1.csv").exists()
    assert submitted_indexes == [0, 1]
    assert load_state(state_path(config), 1_000.0).pending_release == []


def test_blocked_source_keeps_the_refresh_due(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.config import load_config
    from tckestrel.desired import DesiredState
    from tckestrel.matrix import Cell
    from tckestrel.replicas import FileRecord
    from tckestrel.run import TickResult, _one_pass, load_state, state_path

    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.1,0\nT2_US_UCSD,0,0.1\n",
        encoding="utf-8",
    )
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
                submit={"prom_path": str(tmp_path / "prom")},
            )
        )
    )
    _write_complete_list(tmp_path, "/store/mc/old.root")
    ucsd = tmp_path / "prepare" / "T2_US_UCSD__T1_DE_KIT"
    ucsd.mkdir(parents=True)
    (ucsd / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/held.root,100000000000,T2_US_UCSD_Disk\n",
        encoding="utf-8",
    )
    submitted = (
        tmp_path / "run" / "jobs" / "T2_US_UCSD__T1_DE_KIT" / "0" / "files_0.txt"
    )
    submitted.parent.mkdir(parents=True)
    submitted.write_text("/eos/cms/store/mc/held.root\n", encoding="utf-8")
    (tmp_path / "prepare" / "links.csv").write_text(
        "source,dest,rate_gbps,rse,n_jobs,bytes_per_job,selected_bytes,"
        "target_bytes,shortfall,n_files,file_list,datasets\n"
        "T2_CH_CERN,T1_US_FNAL,0.1,T2_CH_CERN_Disk,1,100000000000,"
        "100000000000,100000000000,false,1,T2_CH_CERN__T1_US_FNAL,\n"
        "T2_US_UCSD,T1_DE_KIT,0.1,T2_US_UCSD_Disk,1,100000000000,"
        "100000000000,100000000000,false,1,T2_US_UCSD__T1_DE_KIT,\n",
        encoding="utf-8",
    )
    (tmp_path / "prepare" / "prepare_summary.json").write_text(
        '{"job_rate_gbps": 0.1, "bytes_per_job": 100000000000, "cells": ['
        '{"source": "T2_CH_CERN", "dest": "T1_US_FNAL", "n_jobs": 1},'
        '{"source": "T2_US_UCSD", "dest": "T1_DE_KIT", "n_jobs": 1}'
        "]}\n",
        encoding="utf-8",
    )
    desired = DesiredState(
        name="2026-12-08T090000Z",
        state="running",
        reason="start",
        cells=(
            Cell("T2_CH_CERN", "T1_US_FNAL", 0.1),
            Cell("T2_US_UCSD", "T1_DE_KIT", 0.1),
        ),
    )

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return f"{site}_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            names = {
                "T2_CH_CERN_Disk": ("new.root",),
                "T2_US_UCSD_Disk": ("held.root", "kept.root"),
            }[rse]
            for name in names:
                yield FileRecord(
                    lfn=f"/store/mc/{name}",
                    size_bytes=100_000_000_000,
                    rse=rse,
                )

    class Conn:
        def close(self) -> None:
            return None

    class Once(_Backend):
        def __init__(self, jobs: list[JobRecord]) -> None:
            super().__init__(jobs)
            self.calls = 0

        def remove_jobs(self, ids: list[str]) -> int:
            self.calls += 1
            if self.calls == 1:
                return 0
            return super().remove_jobs(ids)

    plans: list[list[object]] = []

    def record_plan(config: object, cells: list[object], *args: object, **kwargs: object):
        plans.append(cells)
        return TickResult(actions=[], live_jobs=[])

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    monkeypatch.setattr("tckestrel.run.run_tick", record_plan)
    monkeypatch.setattr(
        "tckestrel.run.write_tick_metrics",
        lambda *args, **kwargs: (tmp_path / "a.prom", tmp_path / "b.prom"),
    )
    cern_job = JobRecord(
        id="9.0",
        status="Running",
        dest="T1_US_FNAL",
        source="T2_CH_CERN",
        campaign_id=config.campaign_id,
        run_id="T2_CH_CERN__T1_US_FNAL",
        job_id="T2_CH_CERN__T1_US_FNAL__0",
    )
    ucsd_job = JobRecord(
        id="4.0",
        status="Running",
        dest="T1_DE_KIT",
        source="T2_US_UCSD",
        campaign_id=config.campaign_id,
        run_id="T2_US_UCSD__T1_DE_KIT",
        job_id="T2_US_UCSD__T1_DE_KIT__0",
    )
    backend = Once([cern_job, ucsd_job])
    cern = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL"
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_000.0,
        desired=desired,
    )
    assert "/store/mc/old.root" in (cern / "job_0.csv").read_text(encoding="utf-8")
    assert "/store/mc/kept.root" in (ucsd / "job_0.csv").read_text(encoding="utf-8")
    assert "held.root" not in (ucsd / "job_0.csv").read_text(encoding="utf-8")
    link_rows = list(
        csv.DictReader((tmp_path / "prepare" / "links.csv").open(encoding="utf-8"))
    )
    assert {row["source"] for row in link_rows} == {"T2_CH_CERN", "T2_US_UCSD"}
    summary = json.loads(
        (tmp_path / "prepare" / "prepare_summary.json").read_text(encoding="utf-8")
    )
    assert {cell["source"] for cell in summary["cells"]} == {"T2_CH_CERN", "T2_US_UCSD"}
    fnal = next(cell for cell in plans[0] if cell.dest == "T1_US_FNAL")  # type: ignore[attr-defined]
    assert fnal.n_jobs == 1
    assert len(fnal.file_slices) == 1
    assert load_state(state_path(config), 1_000.0).prepared_at is None
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_060.0,
        desired=desired,
    )
    assert "/store/mc/old.root" in (cern / "job_0.csv").read_text(encoding="utf-8")
    assert load_state(state_path(config), 1_060.0).pending_release[0].id == "9.0"
    assert load_state(state_path(config), 1_060.0).prepared_at is None
    _one_pass(
        config,
        [],
        backend,
        validate=False,
        clock=lambda: 1_120.0,
        desired=desired,
    )
    assert "/store/mc/new.root" in (cern / "job_0.csv").read_text(encoding="utf-8")
    assert load_state(state_path(config), 1_120.0).prepared_at == 1_120.0


def _running_home(tmp_path: Path, rate_gbps: float = 0.1):
    from tckestrel.config import load_config

    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        f"source,T1_US_FNAL\nT2_CH_CERN,{rate_gbps}\n", encoding="utf-8"
    )
    return load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
                submit={"prom_path": str(tmp_path / "prom")},
            )
        )
    )


def _running_desired(rate_gbps: float = 0.1):
    from tckestrel.desired import DesiredState
    from tckestrel.matrix import Cell

    return DesiredState(
        name="2026-12-07T210000Z",
        state="running",
        reason="start",
        cells=(Cell("T2_CH_CERN", "T1_US_FNAL", rate_gbps),),
    )


def _write_complete_list(home: Path, lfn: str) -> None:
    directory = home / "prepare" / "T2_CH_CERN__T1_US_FNAL"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "job_0.csv").write_text(
        f"lfn,bytes,rse\n{lfn},100000000000,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )


def _loop_yaml(
    tmp_path: Path,
    fixtures_dir: Path,
    *,
    campaign_id: str = "test-onelink",
) -> Path:
    return dump_controller(
        tmp_path / "controller.yaml",
        campaign_id=campaign_id,
        matrix=fixtures_dir / "one_link.csv",
        submit={"prom_path": str(tmp_path / "prom")},
    )


def _catalog(monkeypatch: pytest.MonkeyPatch, sizes: dict[str, int]) -> list[str]:
    """Serve ``sizes[disk]`` files. Returns the disks as they are read."""
    from tckestrel.replicas import FileRecord

    read: list[str] = []

    class Catalog:
        def __init__(self, connection: object, progress: object = None) -> None:
            return None

        def disk_rse(self, site: str) -> str:
            return f"{site}_Disk"

        def iter_files(self, rse: str, regexp: str | None = None):
            read.append(rse)
            for index in range(sizes[rse]):
                yield FileRecord(
                    lfn=f"/store/mc/{rse}/new{index}.root",
                    size_bytes=200_000_000_000,
                    rse=rse,
                )

    class Conn:
        def close(self) -> None:
            return None

    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", lambda: Conn())
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", Catalog)
    return read


def _desired_links(*links: tuple[str, str]):
    from tckestrel.desired import DesiredState
    from tckestrel.matrix import Cell

    return DesiredState(
        name="2026-12-07T210000Z",
        state="running",
        reason="",
        cells=tuple(Cell(source=s, dest=d, rate_gbps=0.1) for s, d in links),
    )


CERN_FNAL = ("T2_CH_CERN", "T1_US_FNAL")
UCSD_KIT = ("T2_US_UCSD", "T1_DE_KIT")


def test_an_edit_prepares_only_the_new_link(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.run import _running_cells

    config = _running_home(tmp_path)
    _write_complete_list(tmp_path, "/store/mc/keep.root")
    read = _catalog(monkeypatch, {"T2_US_UCSD_Disk": 5})
    cells = _running_cells(config, _desired_links(CERN_FNAL, UCSD_KIT))
    assert read == ["T2_US_UCSD_Disk"]
    assert [len(cell.file_slices) for cell in cells] == [1, 1]
    kept = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    assert "/store/mc/keep.root" in kept.read_text(encoding="utf-8")


def test_a_link_that_leaves_and_returns_gets_fresh_lists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.run import _running_cells

    config = _running_home(tmp_path)
    _write_complete_list(tmp_path, "/store/mc/old.root")
    _catalog(monkeypatch, {"T2_US_UCSD_Disk": 5, "T2_CH_CERN_Disk": 5})
    job = tmp_path / "prepare" / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    _running_cells(config, _desired_links(UCSD_KIT))
    assert not job.exists()
    _running_cells(config, _desired_links(CERN_FNAL))
    assert "/store/mc/T2_CH_CERN_Disk/new0.root" in job.read_text(encoding="utf-8")


def test_a_short_source_does_not_block_the_refresh_of_another(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel.controller import LoopState
    from tckestrel.run import _running_cells

    config = _running_home(tmp_path)
    _write_complete_list(tmp_path, "/store/mc/keep.root")
    _catalog(monkeypatch, {"T2_CH_CERN_Disk": 0, "T2_US_UCSD_Disk": 5})
    state = LoopState(started_at=0.0)
    cells = _running_cells(
        config,
        _desired_links(CERN_FNAL, UCSD_KIT),
        refresh=True,
        state=state,
        now=5_000.0,
    )
    lists = tmp_path / "prepare"
    assert "/store/mc/keep.root" in (
        lists / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert "new0.root" in (
        lists / "T2_US_UCSD__T1_DE_KIT" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert [len(cell.file_slices) for cell in cells] == [1, 1]
    assert state.prepared_at == 5_000.0
