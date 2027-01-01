"""The controller against a schedd and a catalog that fail."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import time
from collections import Counter
from pathlib import Path

import pytest

import fake_schedd
from fake_schedd import FakeCatalog, FakeSchedd
from helpers import certificate, dump_controller
from tckestrel.backends import condor
from tckestrel.cli import main
from tckestrel.log import configure
from tckestrel.run import load_health, run_command

LINK = ("T2_CH_CERN", "T1_US_FNAL")


@pytest.fixture
def schedd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeSchedd:
    """A 0.5 Gbps link of 5 jobs, on a fake schedd that takes 2 jobs a submit."""
    (tmp_path / "rates.csv").write_text(
        "source,T1_US_FNAL\nT2_CH_CERN,0.5\n", encoding="utf-8"
    )
    dump_controller(
        tmp_path / "controller.yaml",
        matrix=tmp_path / "rates.csv",
        campaign_id="camp",
        plan={"target_rate_gbps": 0.1},
        payload={"xrdhover_version": "0.6.10"},
        submit={"condor_pool": "pool.example", "condor_schedd": "schedd.example"},
    )
    fake = FakeSchedd(tmp_path / "fake_schedd")
    monkeypatch.setenv("PATH", f"{fake.bin}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("X509_USER_PROXY", "")
    monkeypatch.setattr("tckestrel.rucio_db.connect_rucio", fake_schedd.FakeConnection)
    monkeypatch.setattr("tckestrel.rucio_db.OracleCatalog", FakeCatalog)
    monkeypatch.setattr("tckestrel.submit.iter_chunks.__defaults__", (2,))
    fake_schedd.prepare_home(tmp_path)
    return fake


def _run(passes: int, between: dict[int, object] | None = None) -> int:
    """Run the loop. ``between[n]`` is called in the sleep after pass ``n``."""
    # Here and not in the fixture: pytest replaces stderr after setup.
    configure("INFO")
    done = {"n": 0}

    def sleep(seconds: float) -> None:
        done["n"] += 1
        step = (between or {}).get(done["n"])
        if step is not None:
            step()  # type: ignore[operator]
        if done["n"] == passes:
            signal.raise_signal(signal.SIGTERM)

    return run_command(None, run_once=False, dry_run=False, sleep=sleep)


def _slots(schedd: FakeSchedd) -> list[str]:
    """Slot numbers in the queue. A slot submitted twice shows twice."""
    return sorted(job["TckestrelJobId"].rsplit("__", 1)[1] for job in schedd.jobs())


FULL = ["0", "1", "2", "3", "4"]


def test_a_failed_query_is_retried(
    schedd: FakeSchedd, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    seen: list[int] = []
    code = _run(
        5,
        {
            1: lambda: (schedd.finish(*LINK), schedd.fault("condor_q", "fail", 2)),
            3: lambda: seen.append(load_health(tmp_path).failures),  # type: ignore[union-attr]
        },
    )
    assert code == 0
    assert _slots(schedd) == FULL
    assert seen == [2]
    err = capsys.readouterr().err
    assert "pass failed (2 in a row), next try in 60 s: condor_q failed (1)" in err
    assert "pass succeeded after 2 failed" in err
    assert "Traceback" not in err


def test_the_first_pass_may_fail(schedd: FakeSchedd) -> None:
    schedd.fault("condor_q", "fail")
    assert _run(3) == 0
    assert _slots(schedd) == FULL


@pytest.mark.parametrize("mode", ["fail", "fail-late"])
@pytest.mark.parametrize("after", [0, 1, 2])
def test_a_submit_that_fails_partway_fills_each_slot_once(
    schedd: FakeSchedd, mode: str, after: int
) -> None:
    schedd.fault("condor_submit", mode, after=after)
    assert _run(1) == 0
    landed = {(j["ClusterId"], j["ProcId"]) for j in schedd.jobs()}
    # The chunk that failed is short. The others land on the same pass.
    lost = 0 if mode == "fail-late" else [2, 2, 1][after]
    assert len(landed) == 5 - lost
    assert _run(3) == 0
    assert _slots(schedd) == FULL
    # The jobs that did land are kept, not replaced.
    assert landed <= {(j["ClusterId"], j["ProcId"]) for j in schedd.jobs()}


@pytest.mark.parametrize("after", [0, 1, 2])
def test_a_rate_change_survives_a_failed_submit(
    schedd: FakeSchedd, tmp_path: Path, after: int
) -> None:
    assert _run(2) == 0
    old = {job["ClusterId"] for job in schedd.jobs()}
    controller = tmp_path / "controller.yaml"
    controller.write_text(
        controller.read_text(encoding="utf-8").replace(
            "target_rate_gbps: 0.1", "target_rate_gbps: 0.05"
        ),
        encoding="utf-8",
    )
    schedd.fault("condor_submit", "fail", after=after)
    schedd.fault("condor_rm", "fail")
    assert _run(5) == 0
    assert _slots(schedd) == sorted(str(index) for index in range(10))
    assert not old & {job["ClusterId"] for job in schedd.jobs()}


@pytest.mark.parametrize("tool", ["condor_q", "condor_submit"])
@pytest.mark.parametrize("mode", ["hang", "hang-late"])
def test_a_hung_command_is_stopped(
    schedd: FakeSchedd,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tool: str,
    mode: str,
) -> None:
    monkeypatch.setattr(condor, "_DEFAULT_TIMEOUT_S", 1.0)
    monkeypatch.setattr(condor, "_TIMEOUT_S", {})
    schedd.fault(tool, mode)
    started = time.monotonic()
    assert _run(3) == 0
    assert time.monotonic() - started < 20
    assert _slots(schedd) == FULL
    assert f"{tool} did not finish in 1 s and was stopped" in capsys.readouterr().err
    left = subprocess.run(["ps", "-eo", "args"], capture_output=True, text=True).stdout
    assert str(schedd.root) not in left


def test_a_removed_link_is_retried_when_condor_rm_fails(
    schedd: FakeSchedd, tmp_path: Path
) -> None:
    def drop_link() -> None:
        (tmp_path / "matrix.csv").write_text("source,T1_US_FNAL\n", encoding="utf-8")
        schedd.fault("condor_rm", "fail")

    assert _run(5, {1: drop_link}) == 0
    assert schedd.jobs() == []
    assert schedd.calls("condor_rm") == 2


def test_a_dropped_database_session_keeps_the_running_links(
    schedd: FakeSchedd, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def add_link_without_a_database() -> None:
        (tmp_path / "matrix.csv").write_text(
            "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.5,0.1\n", encoding="utf-8"
        )
        monkeypatch.setattr(FakeCatalog, "fail_after", 3)
        schedd.finish(*LINK)

    seen: list[Counter] = []

    def dests() -> None:
        seen.append(Counter(job["TckestrelDest"] for job in schedd.jobs()))

    def database_is_back() -> None:
        dests()
        monkeypatch.setattr(FakeCatalog, "fail_after", None)

    assert _run(6, {1: add_link_without_a_database, 4: database_is_back, 6: dests}) == 0
    assert seen == [{"T1_US_FNAL": 5}, {"T1_US_FNAL": 5, "T1_DE_KIT": 1}]
    health = load_health(tmp_path)
    assert health is not None and health.failures == 0


def test_a_link_that_cannot_be_written_is_reported_and_the_others_run(
    schedd: FakeSchedd,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from tckestrel import run

    # T1_DE_KIT is planned before T1_US_FNAL.
    (tmp_path / "matrix.csv").write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.5,0.1\n", encoding="utf-8"
    )
    real = run.render_slot

    def render_slot(config: object, source: str, dest: str, **kwargs: object):
        if dest == "T1_DE_KIT":
            raise run.RenderError("bad list")
        return real(config, source, dest, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(run, "render_slot", render_slot)
    assert _run(2) == 0
    assert Counter(job["TckestrelDest"] for job in schedd.jobs()) == {"T1_US_FNAL": 5}
    health = load_health(tmp_path)
    assert health is not None and health.failures == 2
    assert health.error == "T2_CH_CERN,T1_DE_KIT: submit failed: bad list"
    err = capsys.readouterr().err
    assert "reason=submit-failed" in err
    assert "Traceback" not in err

    monkeypatch.setattr(run, "render_slot", real)
    assert _run(2) == 0
    assert len(schedd.jobs()) == 6
    health = load_health(tmp_path)
    assert health is not None and health.failures == 0


def test_a_bug_in_a_pass_logs_a_traceback_and_the_loop_goes_on(
    schedd: FakeSchedd, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel import run

    real = run._one_pass
    calls = {"n": 0}

    def one_pass(*args: object, **kwargs: object) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise KeyError("boom")
        real(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(run, "_one_pass", one_pass)
    assert _run(3) == 0
    assert "Traceback" in capsys.readouterr().err
    assert _slots(schedd) == FULL


def test_an_unreadable_state_file_fails_the_pass_and_replaces_nothing(
    schedd: FakeSchedd, tmp_path: Path
) -> None:
    assert _run(2) == 0
    before = schedd.jobs()
    state = tmp_path / "run" / "loop_state.json"
    state.chmod(0)
    try:
        assert _run(2) == 0
    finally:
        state.chmod(0o644)
    assert schedd.jobs() == before
    health = load_health(tmp_path)
    assert health is not None and health.failures == 2


def test_metrics_and_status_report_failed_passes(
    schedd: FakeSchedd, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(1) == 0
    schedd.fault("condor_q", "fail", 2)
    assert _run(2) == 0
    text = (tmp_path / "prom" / "tckestrel_health_camp.prom").read_text(encoding="utf-8")
    assert 'tckestrel_loop_failed_passes{campaign_id="camp"} 2' in text
    # The earlier good pass is remembered across a restart.
    saved = json.loads((tmp_path / "run" / "last_pass.json").read_text(encoding="utf-8"))
    assert saved["succeeded_at"] is not None
    assert "tckestrel_loop_last_success_timestamp_seconds" in text
    capsys.readouterr()
    assert main(["status"]) == 0
    assert "FAILED, 2 in a row: condor_q failed (1)" in capsys.readouterr().out


def test_jobs_that_read_nothing_are_not_resubmitted_in_a_storm(
    schedd: FakeSchedd, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(2) == 0
    submits = schedd.calls("condor_submit")
    schedd.finish(*LINK, 3)
    assert _run(5) == 0
    assert schedd.calls("condor_submit") == submits
    assert "reason=no-reads" in capsys.readouterr().err
    schedd.age(900)
    assert _run(3) == 0
    assert schedd.calls("condor_submit") == 2 * submits
    assert _slots(schedd) == FULL


def _edit(path: Path, old: str, new: str) -> None:
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new), encoding="utf-8")


def _rates(schedd: FakeSchedd) -> list[float]:
    return sorted(float(job["TckestrelRateGbps"]) for job in schedd.jobs())


@pytest.mark.parametrize("text", [None, "{broken"])
def test_a_lost_state_file_replaces_nothing(
    schedd: FakeSchedd, tmp_path: Path, text: str | None
) -> None:
    assert _run(2) == 0
    before = schedd.jobs()
    state = tmp_path / "run" / "loop_state.json"
    state.unlink()
    if text is not None:
        state.write_text(text, encoding="utf-8")
    assert _run(3) == 0
    ids = [(job["ClusterId"], job["ProcId"]) for job in before]
    assert [(job["ClusterId"], job["ProcId"]) for job in schedd.jobs()] == ids


def test_a_rate_sets_edit_ends_at_the_matrix_rate(
    schedd: FakeSchedd, tmp_path: Path
) -> None:
    _edit(
        tmp_path / "controller.yaml",
        "target_rate_gbps: 0.1",
        "target_rate_gbps: 0.1\n  rate_sets: {rest: [0.4, 0.1]}",
    )
    _edit(tmp_path / "matrix.csv", "0.5", "1.5")
    assert _run(2) == 0
    assert _rates(schedd) == [0.1] * 3 + [0.4] * 3
    before = {(job["ClusterId"], job["ProcId"]) for job in schedd.jobs()}
    # Two edits: a smaller link, then another set. A job keeps its place when
    # its rate is still right.
    _edit(tmp_path / "matrix.csv", "1.5", "1.0")
    assert _run(4) == 0
    assert _rates(schedd) == [0.1] * 2 + [0.4] * 2
    after = {(job["ClusterId"], job["ProcId"]) for job in schedd.jobs()}
    assert len(after & before) == 3
    _edit(tmp_path / "controller.yaml", "[0.4, 0.1]", "[0.3, 0.2]")
    assert _run(4) == 0
    assert _rates(schedd) == [0.2] * 2 + [0.3] * 2


def _age(schedd: FakeSchedd, home: Path, seconds: int) -> None:
    """Move the queue and the saved stop back in time."""
    schedd.age(seconds)
    path = home / "run" / "loop_state.json"
    state = json.loads(path.read_text(encoding="utf-8"))
    for stop in state["stopped"].values():
        stop["since"] -= seconds
    path.write_text(json.dumps(state), encoding="utf-8")


def test_a_broken_payload_stops_its_link_and_a_fix_brings_it_back(
    schedd: FakeSchedd, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def crash() -> None:
        schedd.finish(*LINK, 127, wall=8.0)

    # Pass 2 sees the jobs run. They fail, and no pass submits again.
    assert _run(8, {2: crash}) == 0
    assert len(schedd.jobs()) == 5
    assert "reason=setup" in capsys.readouterr().err
    assert main(["status"]) == 0
    note = "setup exit 127 (5 jobs, 5 workers); probe in 15 min"
    assert note in capsys.readouterr().out
    # Still broken: three probes, then another wait.
    _age(schedd, tmp_path, 901)
    assert _run(8, {2: crash}) == 0
    assert len(schedd.jobs()) == 3
    # Fixed: three probes, and the rest once one of them has run for 90 s.
    _age(schedd, tmp_path, 901)
    assert _run(3) == 0
    assert len(_slots(schedd)) == 3
    schedd.age(90)
    assert _run(2) == 0
    assert _slots(schedd) == FULL


def test_one_bad_worker_costs_only_its_own_jobs(schedd: FakeSchedd) -> None:
    assert _run(2) == 0
    kept = schedd.jobs()[1:]
    schedd.finish(*LINK, 2, wall=8.0, limit=1)
    assert _run(2) == 0
    jobs = [job for job in schedd.jobs() if job["JobStatus"] != 4]
    assert len(jobs) == 5
    ids = {(job["ClusterId"], job["ProcId"]) for job in jobs}
    assert {(job["ClusterId"], job["ProcId"]) for job in kept} <= ids


def test_a_proxy_that_ends_too_soon_submits_nothing(
    schedd: FakeSchedd, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _edit(tmp_path / "controller.yaml", "campaign_id: camp", "campaign_id: camp\nauth: {proxy: {min_ttl_s: 90000}}")
    proxy = Path(os.environ["X509_USER_PROXY"])
    good = proxy.read_text(encoding="utf-8")
    assert _run(2) == 0
    before = schedd.jobs()
    schedd.finish(*LINK, 0)
    proxy.write_text(certificate(1), encoding="utf-8")
    assert _run(2) == 0
    assert _slots(schedd) == []
    assert "has 24.0 h left, and a job needs 25.0 h" in capsys.readouterr().err
    proxy.write_text(good, encoding="utf-8")
    assert _run(2) == 0
    assert len(schedd.jobs()) == len(before)


def test_held_jobs_are_replaced(
    schedd: FakeSchedd, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(2) == 0
    before = {(job["ClusterId"], job["ProcId"]) for job in schedd.jobs()}
    schedd.set_status(*LINK, fake_schedd.HELD, "no space left")
    assert _run(3) == 0
    assert {(job["ClusterId"], job["ProcId"]) for job in schedd.jobs()} == before
    schedd.age(900)
    assert _run(3) == 0
    after = {(job["ClusterId"], job["ProcId"]) for job in schedd.jobs()}
    assert len(after) == 5 and not after & before
    assert _slots(schedd) == FULL
    assert "removing 5 held jobs: no space left" in capsys.readouterr().err


def test_a_lost_state_file_does_not_reuse_a_directory(
    schedd: FakeSchedd, tmp_path: Path
) -> None:
    assert _run(2) == 0
    before = {job["Iwd"] for job in schedd.jobs()}
    schedd.finish(*LINK, 0)
    (tmp_path / "run" / "loop_state.json").unlink()
    assert _run(2) == 0
    after = {job["Iwd"] for job in schedd.jobs()}
    assert len(after) == 5 and not after & before


def test_old_directories_go_and_queued_ones_stay(
    schedd: FakeSchedd, tmp_path: Path
) -> None:
    assert _run(2) == 0
    done = [Path(job["Iwd"]) for job in schedd.jobs()]
    schedd.finish(*LINK, 0)
    assert _run(2) == 0
    queued = [Path(job["Iwd"]) for job in schedd.jobs()]
    for path in (tmp_path / "run").rglob("*"):
        os.utime(path, (1, 1))
    state = tmp_path / "run" / "loop_state.json"
    raw = json.loads(state.read_text(encoding="utf-8"))
    raw["prepared_at"] = 1.0
    state.write_text(json.dumps(raw), encoding="utf-8")
    assert _run(1) == 0
    assert not any(path.exists() for path in done)
    assert all(path.is_dir() for path in queued)
    assert list((tmp_path / "run" / "batches").iterdir()) == []


def test_the_lists_of_a_link_are_resolved_once_per_pass(
    schedd: FakeSchedd, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tckestrel import run

    calls: list[object] = []
    real = run.resolve_cell
    monkeypatch.setattr(
        run, "resolve_cell", lambda *a, **k: calls.append(a) or real(*a, **k)
    )
    assert _run(2) == 0
    assert _slots(schedd) == FULL
    assert len(calls) == 1
