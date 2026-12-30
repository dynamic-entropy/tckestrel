"""Delay-aware tick: fake Condor. Rates come from .prom files."""

from dataclasses import replace
from pathlib import Path

import pytest

from helpers import dump_controller, write_link_campaign
from tckestrel.backends.condor import CondorError, RecordingCondor
from tckestrel.scheduler import JobRecord, JobSpec
from tckestrel.config import load_config
from tckestrel.controller import (
    CellAction,
    LoopState,
    PendingRelease,
    cell_key,
    commit_state,
    plan_tick,
)
from tckestrel.home import job_dir
from tckestrel.jdl import JdlError
from tckestrel.metrics import encode_loop_metrics, write_tick_metrics
from tckestrel.run import run_tick
from tckestrel.plan import build_plan
from tckestrel.render import RenderError
from tckestrel.resolve import ResolveError
from tckestrel.submit import SubmitError

SOURCE = "T2_CH_CERN"
DEST = "T1_UK_RAL"
RUN = "T2_CH_CERN__T1_UK_RAL"
NOW = 1_700_000_000.0


def _gbps_bps(gbps: float) -> float:
    return gbps * 1e9 / 8.0


def _config(
    tmp_path: Path,
    rate_gbps: float,
    *,
    plan: dict | None = None,
    submit: dict | None = None,
):
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(f"source,{DEST}\n{SOURCE},{rate_gbps}\n", encoding="utf-8")
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan=plan,
        submit=submit,
    )
    return load_config(path)


def _job(index: int, **overrides: object) -> JobRecord:
    fields: dict[str, object] = {
        "id": f"{index + 1}.0",
        "status": "Idle",
        "dest": DEST,
        "source": SOURCE,
        "campaign_id": "x",
        "run_id": RUN,
        "job_id": f"{RUN}__{index}",
    }
    fields.update(overrides)
    return JobRecord(**fields)  # type: ignore[arg-type]


def _tick(config, jobs, state):
    cells = build_plan(config)
    return plan_tick(cells, jobs, state)


def test_tick_metrics_use_the_live_queue_only(tmp_path: Path) -> None:
    prom = tmp_path / "prom"
    config = _config(tmp_path, 0.1, submit={"prom_path": str(prom)})
    live = _job(0, status="Running", glidein_site=DEST)
    done = _job(1, status="Completed", exit_code=0)

    class SplitCondor:
        def query(self, campaign_id: str, source: str | None = None, dest: str | None = None):
            return [live]

        def history(
            self,
            campaign_id: str,
            source: str | None = None,
            dest: str | None = None,
            limit: int = 200,
        ):
            return [done]

    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.1)
    tick = run_tick(
        config,
        build_plan(config),
        SplitCondor(),
        state,
        NOW,
        lambda *_args: None,
    )
    assert [job.id for job in tick.live_jobs] == [live.id]
    inventory, decision = write_tick_metrics(
        config, tick.live_jobs, tick.actions, state, NOW
    )
    text = inventory.read_text(encoding="utf-8")
    assert 'status="Running"' in text
    assert 'status="Completed"' not in text
    assert decision.name == "tckestrel_loop_x.prom"
    assert decision.is_file()


def test_removed_is_not_a_job(tmp_path: Path) -> None:
    prom = tmp_path / "prom"
    config = _config(
        tmp_path,
        0.4,
        plan={"target_rate_gbps": 0.1},
        submit={"prom_path": str(prom)},
    )
    running = _job(0, status="Running")
    gone = _job(1, status="Removed")
    condor = RecordingCondor()
    condor.jobs = [running, gone]
    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.1)
    tick = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    )
    assert [job.status for job in tick.live_jobs] == ["Running"]
    assert gone.id not in tick.actions[0].remove
    assert 1 in tick.actions[0].job_indexes
    inventory, _decision = write_tick_metrics(
        config, tick.live_jobs, tick.actions, state, NOW
    )
    text = inventory.read_text(encoding="utf-8")
    assert 'status="Removed"' not in text
    assert 'status="Completed"' not in text
    assert 'status="Running"} 1' in text
    assert 'status="Idle"} 0' in text
    assert 'status="Held"} 0' in text


def test_saved_stop_clears_when_the_queue_is_empty(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    state = LoopState(started_at=NOW)
    state.stopped[cell_key(SOURCE, DEST)] = "setup exit 2"
    action = _tick(config, [], state)[0]
    assert action.reason == "replenish"
    assert action.submit_n == 4
    assert action.job_indexes == (0, 1, 2, 3)
    assert action.stop_reason == ""
    commit_state(state, [action], NOW)
    assert cell_key(SOURCE, DEST) not in state.stopped


def test_history_setup_does_not_block_the_target(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    done = _job(0, status="Completed", exit_code=2, remote_wall_s=8.0)

    class SplitCondor:
        def query(self, campaign_id: str, source: str | None = None, dest: str | None = None):
            return []

        def history(
            self,
            campaign_id: str,
            source: str | None = None,
            dest: str | None = None,
            limit: int = 200,
        ):
            return [done]

        def submit_many(self, specs: list) -> list:
            return []

    action = run_tick(
        config,
        build_plan(config),
        SplitCondor(),
        LoopState(started_at=NOW, applied_target_rate_gbps=0.1),
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    ).actions[0]
    assert action.reason == "replenish"
    assert action.submit_n == 4
    assert action.job_indexes == (0, 1, 2, 3)
    assert action.stop_reason == ""


def test_encode_loop_metrics_one_cell() -> None:
    action = CellAction(
        source=SOURCE,
        dest=DEST,
        run_id=RUN,
        target_gbps=500.0,
        n_target=5000,
        n_idle=5000,
        n_running=0,
        n_held=0,
        n_inflight=5000,
        achieved_gbps=0.0,
        credited_gbps=500.0,
        submit_n=0,
        job_indexes=(),
        remove=(),
        stop_reason="",
        reason="hold",
    )
    text = encode_loop_metrics([action], "cern-ral", submits_last_minute=0)
    assert 'tckestrel_loop_inflight{campaign_id="cern-ral",source="T2_CH_CERN",dest="T1_UK_RAL",run_id="T2_CH_CERN__T1_UK_RAL"} 5000' in text
    assert 'tckestrel_loop_target_gbps{campaign_id="cern-ral",source="T2_CH_CERN",dest="T1_UK_RAL",run_id="T2_CH_CERN__T1_UK_RAL"} 500' in text
    assert 'tckestrel_loop_reason{campaign_id="cern-ral",source="T2_CH_CERN",dest="T1_UK_RAL",run_id="T2_CH_CERN__T1_UK_RAL",reason="hold"} 1' in text
    assert 'tckestrel_loop_stopped{campaign_id="cern-ral",source="T2_CH_CERN",dest="T1_UK_RAL",run_id="T2_CH_CERN__T1_UK_RAL"} 0' in text
    assert 'tckestrel_loop_submits_per_minute{campaign_id="cern-ral"} 0' in text


def test_cern_ral_five_thousand_idle_holds_for_three_ticks(tmp_path: Path) -> None:
    """500 Gbps CERN→RAL, N=5000. Idle is in-flight: achieved 0 must not add jobs."""
    config = _config(
        tmp_path,
        500.0,
        plan={"target_rate_gbps": 0.1},
    )
    cells = build_plan(config)
    assert cells[0].n_jobs == 5000
    assert cells[0].job_rate_gbps == pytest.approx(0.1)
    assert cells[0].rate_gbps == pytest.approx(500.0)

    jobs = [_job(index) for index in range(5000)]
    state = LoopState(started_at=NOW - 10)
    for tick in range(3):
        actions = plan_tick(cells, jobs, state)
        assert len(actions) == 1
        action = actions[0]
        assert action.n_inflight == 5000
        assert action.n_idle == 5000
        assert action.n_running == 0
        assert action.submit_n == 0
        assert action.remove == ()
        assert action.reason == "hold"
        assert action.credited_gbps == pytest.approx(500.0)
        assert action.achieved_gbps == pytest.approx(0.0)


def test_full_idle_set_holds(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"target_rate_gbps": 0.1})
    jobs = [_job(index) for index in range(10)]
    action = _tick(config, jobs, LoopState(started_at=NOW))[0]
    assert action.n_target == 10
    assert action.n_idle == 10
    assert action.submit_n == 0
    assert action.reason == "hold"


def test_one_pass_submits_every_free_index(tmp_path: Path) -> None:
    config = _config(
        tmp_path,
        500.0,
        plan={"target_rate_gbps": 0.1},
    )
    state = LoopState(started_at=NOW)
    first = _tick(config, [], state)[0]
    assert first.submit_n == 5000
    assert first.n_target == 5000
    assert first.job_indexes == tuple(range(5000))
    jobs = [_job(index) for index in range(100)]
    second = _tick(config, jobs, state)[0]
    assert second.submit_n == 4900
    assert second.job_indexes[0] == 100
    assert second.job_indexes[-1] == 4999


def test_replenish_asks_for_the_next_job_index(tmp_path: Path) -> None:
    config = _config(
        tmp_path,
        1.0,
        plan={"target_rate_gbps": 0.1},
    )
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(
            index,
            status="Running",
            chirp_achieved_rate=slice_bps,
            chirp_sessions_ok=4,
            chirp_wall_s=600.0,
            glidein_site=DEST,
        )
        for index in range(9)
    ]
    condor = RecordingCondor()
    condor.jobs = list(jobs)
    asked: list[int] = []
    state = LoopState(started_at=NOW - 100, applied_target_rate_gbps=0.1)

    def ask(source: str, dest: str, index: int) -> JobSpec:
        asked.append(index)
        return _slot(config, source, dest, index)

    actions = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        ask,
    ).actions
    assert actions[0].reason == "replenish"
    assert actions[0].submit_n == 1
    assert asked == [9]
    assert state.next_index[cell_key(SOURCE, DEST)] == 10


def test_completed_index_is_submitted_again(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(i, status="Running", chirp_achieved_rate=slice_bps, chirp_wall_s=400.0)
        for i in range(3)
    ]
    jobs.append(_job(3, status="Completed", exit_code=1, remote_wall_s=400.0))
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
    )[0]
    assert action.n_target == 4
    assert action.submit_n == 1
    assert action.job_indexes == (3,)
    assert action.remove == ()


def test_suspended_job_keeps_its_index(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    action = _tick(
        config,
        [
            _job(0, status="Suspended"),
            _job(
                1,
                status="Running",
                chirp_achieved_rate=slice_bps,
                chirp_sessions_ok=2,
            ),
        ],
        LoopState(started_at=NOW),
    )[0]
    assert action.submit_n == 0
    assert action.job_indexes == ()
    assert action.n_inflight == 2


def test_finished_job_is_replenished(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(i, status="Running", chirp_achieved_rate=slice_bps, chirp_sessions_ok=2)
        for i in range(3)
    ]
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
    )[0]
    assert action.submit_n == 1
    assert action.job_indexes == (3,)
    assert action.reason == "replenish"


def test_setup_exit_stops_the_cell(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    jobs = [
        _job(0, status="Completed", exit_code=127, remote_wall_s=8.0),
        _job(1, status="Idle"),
        _job(2, status="Running", chirp_wall_s=8.0),
    ]
    condor = RecordingCondor()
    condor.jobs = list(jobs)
    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.1)
    actions = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda *_args: pytest.fail("setup must not submit"),
    ).actions
    assert actions[0].reason == "setup"
    assert actions[0].submit_n == 0
    assert actions[0].remove == ("2.0", "3.0")
    assert state.stopped[cell_key(SOURCE, DEST)].startswith("setup exit")
    assert [job.status for job in condor.jobs] == ["Completed"]

    again = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW + 1,
        lambda *_args: pytest.fail("stopped cell must not submit"),
    ).actions
    assert again[0].reason == "stopped"
    assert again[0].submit_n == 0


def test_low_chirp_rate_does_not_remove_the_job(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"target_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(
            index,
            status="Running",
            chirp_achieved_rate=slice_bps,
            chirp_wall_s=400.0,
            chirp_sessions_ok=3,
            glidein_site=DEST,
        )
        for index in range(9)
    ]
    jobs.append(
        _job(
            9,
            status="Running",
            chirp_achieved_rate=0.0,
            chirp_bytes_total=0,
            chirp_wall_s=400.0,
            glidein_site=DEST,
        )
    )
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
    )[0]
    assert action.remove == ()
    assert action.submit_n == 0


def test_young_job_is_not_a_blackhole(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.1, plan={"target_rate_gbps": 0.1})
    jobs = [
        _job(
            0,
            status="Running",
            chirp_achieved_rate=0.0,
            chirp_wall_s=10.0,
            glidein_site=DEST,
        )
    ]
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
    )[0]
    assert action.remove == ()
    assert action.submit_n == 0


def test_glidein_site_does_not_remove_the_job(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(
            0,
            status="Running",
            chirp_achieved_rate=slice_bps,
            glidein_site=DEST,
            job_start_date=int(NOW - 600),
        ),
        _job(
            1,
            status="Running",
            chirp_achieved_rate=slice_bps,
            glidein_site="T2_US_UCSD",
            job_start_date=int(NOW - 600),
        ),
    ]
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
    )[0]
    assert action.remove == ()
    assert action.submit_n == 0


def test_low_rate_does_not_add_jobs_past_x(tmp_path: Path) -> None:
    config = _config(
        tmp_path,
        1.0,
        plan={"target_rate_gbps": 0.1},
    )
    half = _gbps_bps(0.05)
    jobs = [
        _job(
            index,
            status="Running",
            chirp_achieved_rate=half,
            chirp_sessions_ok=8,
            chirp_sessions_fail=0,
            chirp_wall_s=400.0,
            glidein_site=DEST,
        )
        for index in range(10)
    ]
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
    )[0]
    assert action.credited_gbps == pytest.approx(0.5)
    assert action.reason == "hold"
    assert action.submit_n == 0


def test_full_cell_holds_when_the_rate_is_a_little_low(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"target_rate_gbps": 0.1})
    near = _gbps_bps(0.098)
    jobs = [
        _job(index, status="Running", chirp_achieved_rate=near, chirp_sessions_ok=2)
        for index in range(10)
    ]
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
    )[0]
    assert action.submit_n == 0
    assert action.reason == "hold"


def test_rising_errors_block_replenish_until_they_stop_rising(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"target_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(
            index,
            status="Running",
            chirp_achieved_rate=slice_bps,
            chirp_sessions_ok=2,
            chirp_errors_total=4 if index == 0 else 0,
        )
        for index in range(9)
    ]
    state = LoopState(started_at=NOW)
    first = _tick(config, jobs, state)[0]
    assert first.submit_n == 0
    assert first.reason == "errors"
    commit_state(state, [first], NOW)
    second = _tick(config, jobs, state)[0]
    assert second.reason == "replenish"
    assert second.submit_n == 1


def test_shortfall_does_not_block_refill(tmp_path: Path) -> None:
    write_link_campaign(
        tmp_path,
        source=SOURCE,
        dest=DEST,
        rate_gbps=0.4,
        file_bytes=122_500_000_000,
        shortfall=True,
    )
    config = _config(
        tmp_path,
        0.4,
        plan={"target_rate_gbps": 0.1},
    )
    early = _tick(config, [], LoopState(started_at=NOW))[0]
    assert early.reason == "replenish"
    assert early.submit_n == 4
    assert early.job_indexes == (0, 1, 2, 3)


def test_unique_files_replenish_without_waiting(tmp_path: Path) -> None:
    write_link_campaign(
        tmp_path,
        source=SOURCE,
        dest=DEST,
        rate_gbps=0.4,
        file_bytes=122_500_000_000,
        shortfall=False,
    )
    config = _config(
        tmp_path,
        0.4,
        plan={"target_rate_gbps": 0.1},
    )
    action = _tick(config, [], LoopState(started_at=NOW))[0]
    assert action.reason == "replenish"
    assert action.submit_n == 4
    assert action.job_indexes == (0, 1, 2, 3)


def test_index_at_or_above_x_is_removed_and_a_live_job_is_not_replaced(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.1, plan={"target_rate_gbps": 0.1})
    rate = _gbps_bps(0.1)
    jobs = [
        _job(0, status="Running", chirp_achieved_rate=rate, chirp_wall_s=400.0),
        _job(1, status="Running", chirp_achieved_rate=rate, chirp_wall_s=400.0),
    ]
    action = _tick(config, jobs, LoopState(started_at=NOW))[0]
    assert action.remove == ("2.0",)
    assert action.submit_n == 0
    assert action.job_indexes == ()


def test_a_link_missing_from_the_matrix_is_removed(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.1, plan={"target_rate_gbps": 0.1})
    condor = RecordingCondor()
    condor.jobs = [
        _job(
            0,
            status="Running",
            source="T1_US_FNAL",
            dest="T2_CH_CERN",
            run_id="T1_US_FNAL__T2_CH_CERN",
            job_id="T1_US_FNAL__T2_CH_CERN__0",
            campaign_id=config.campaign_id,
        )
    ]
    run_tick(
        config,
        build_plan(config),
        condor,
        LoopState(started_at=NOW, applied_target_rate_gbps=0.1),
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    )
    assert condor.removed
    assert "T1_US_FNAL" in condor.removed[0]
    assert "T2_CH_CERN" in condor.removed[0]


def test_a_rate_change_submits_a_new_directory_and_removes_the_old_job(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.2})
    legacy = job_dir(config.home, SOURCE, DEST, 0)
    legacy.mkdir(parents=True)
    marker = legacy / "files_0.txt"
    marker.write_text("old\n", encoding="utf-8")
    condor = RecordingCondor()
    condor.jobs = [_job(0, status="Running", campaign_id=config.campaign_id)]
    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.1)
    dirs: list[Path] = []
    order: list[str] = []
    original_remove = condor.remove_jobs

    def remove_jobs(ids: list[str]) -> int:
        order.append("remove")
        return original_remove(ids)

    condor.remove_jobs = remove_jobs  # type: ignore[method-assign]

    def submit(source: str, dest: str, index: int) -> JobSpec:
        from tckestrel.run import submit_directory

        order.append("submit")
        path = submit_directory(state, config.home, source, dest, index)
        dirs.append(path)
        return _slot(config, source, dest, index)

    action = run_tick(
        config, build_plan(config), condor, state, NOW, submit
    ).actions[0]
    assert action.reason == "rate"
    assert action.job_indexes == (0,)
    assert action.remove == ("1.0",)
    assert order == ["submit", "remove"]
    assert len(dirs) == 1
    assert dirs[0] == legacy / "1"
    assert marker.read_text(encoding="utf-8") == "old\n"
    assert state.applied_target_rate_gbps == pytest.approx(0.1)
    assert state.handoff_rate_gbps == pytest.approx(0.2)
    assert [item.id for item in state.reset_ids] == ["1.0"]


def test_a_saved_id_that_is_still_listed_is_not_submitted_again(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.2})
    old = _job(0, status="Running", campaign_id=config.campaign_id)
    replacement = _job(0, id="9.0", status="Idle", campaign_id=config.campaign_id)

    class Keep:
        def __init__(self) -> None:
            self.jobs = [old, replacement]
            self.calls: list[list[str]] = []

        def query(self, campaign_id: str, source: str | None = None, dest: str | None = None):
            return [job for job in self.jobs if job.campaign_id == campaign_id]

        def remove_jobs(self, ids: list[str]) -> int:
            self.calls.append(list(ids))
            return len(ids)

        def remove(self, campaign_id: str, source: str | None = None, dest: str | None = None) -> int:
            return 0

    condor = Keep()
    state = LoopState(
        started_at=NOW,
        applied_target_rate_gbps=0.1,
        handoff_rate_gbps=0.2,
        reset_ids=[PendingRelease(id=old.id, source=SOURCE, dest=DEST, index=0)],
    )
    asked: list[int] = []
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda _source, _dest, index: asked.append(index),
    ).actions[0]
    assert asked == []
    assert action.job_indexes == ()
    assert action.remove == (old.id,)
    assert condor.calls == [[old.id]]
    assert state.applied_target_rate_gbps == pytest.approx(0.1)
    assert state.handoff_rate_gbps == pytest.approx(0.2)


def test_a_saved_id_that_has_left_stores_the_rate_and_keeps_the_replacement(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.2})
    condor = RecordingCondor()
    condor.jobs = [_job(0, id="9.0", status="Idle", campaign_id=config.campaign_id)]
    state = LoopState(
        started_at=NOW,
        applied_target_rate_gbps=0.1,
        handoff_rate_gbps=0.2,
        reset_ids=[PendingRelease(id="1.0", source=SOURCE, dest=DEST, index=0)],
    )
    asked: list[int] = []
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda _source, _dest, index: asked.append(index),
    ).actions[0]
    assert asked == []
    assert action.submit_n == 0
    assert action.remove == ()
    assert state.reset_ids == []
    assert state.applied_target_rate_gbps == pytest.approx(0.2)
    assert state.handoff_rate_gbps is None


def test_a_file_written_by_the_new_job_survives_the_tick(tmp_path: Path) -> None:
    prom = tmp_path / "prom"
    prom.mkdir()
    config = _config(
        tmp_path,
        0.2,
        plan={"target_rate_gbps": 0.2},
        submit={"prom_path": str(prom)},
    )
    stale = prom / f"xrdhover_{RUN}__x__9.prom"
    stale.write_text("x\n", encoding="utf-8")
    written = prom / f"xrdhover_{RUN}__x__0.prom"

    def submit(source: str, dest: str, index: int) -> JobSpec:
        written.write_text("x\n", encoding="utf-8")
        return _slot(config, source, dest, index)

    run_tick(
        config,
        build_plan(config),
        RecordingCondor(),
        LoopState(started_at=NOW),
        NOW,
        submit,
    )
    assert written.is_file()
    assert not stale.exists()


def test_an_empty_queue_with_no_saved_rate_submits_and_stores_the_rate(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.2})
    condor = RecordingCondor()
    state = LoopState(started_at=NOW)
    asked: list[int] = []
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _record(asked, config, source, dest, index),
    ).actions[0]
    assert asked == [0]
    assert action.reason == "rate"
    assert action.remove == ()
    assert state.reset_ids == []
    assert state.applied_target_rate_gbps == pytest.approx(0.2)
    assert state.handoff_rate_gbps is None


def test_a_later_rate_adopts_the_submitted_rate_and_replaces_again(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.4})
    condor = RecordingCondor()
    condor.jobs = [_job(0, id="9.0", status="Idle", campaign_id=config.campaign_id)]
    state = LoopState(
        started_at=NOW,
        applied_target_rate_gbps=0.1,
        handoff_rate_gbps=0.2,
        reset_ids=[PendingRelease(id="1.0", source=SOURCE, dest=DEST, index=0)],
    )
    asked: list[int] = []
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _record(asked, config, source, dest, index),
    ).actions[0]
    assert asked == [0]
    assert action.remove == ("9.0",)
    assert state.applied_target_rate_gbps == pytest.approx(0.2)
    assert state.handoff_rate_gbps == pytest.approx(0.4)
    assert [item.id for item in state.reset_ids] == ["9.0"]


def test_pending_release_blocks_its_index_until_the_job_leaves(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.2})
    held = _job(0, status="Running", campaign_id=config.campaign_id)
    condor = RecordingCondor()
    condor.jobs = [held]
    state = LoopState(
        started_at=NOW,
        applied_target_rate_gbps=0.1,
        pending_release=[PendingRelease(id=held.id, source=SOURCE, dest=DEST, index=0)],
    )
    asked: list[int] = []
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _record(asked, config, source, dest, index),
    ).actions[0]
    assert asked == [1]
    assert action.job_indexes == (1,)
    assert held.id in action.remove

    condor.jobs = []
    state.pending_release = []
    state.reset_ids = [PendingRelease(id="8.0", source=SOURCE, dest=DEST, index=1)]
    condor.jobs = [
        _job(1, id="8.0", status="Running", campaign_id=config.campaign_id),
        _job(1, id="7.0", status="Idle", campaign_id=config.campaign_id),
    ]

    class Keep:
        def query(self, campaign_id: str, source: str | None = None, dest: str | None = None):
            return [job for job in condor.jobs if job.campaign_id == campaign_id]

        def remove_jobs(self, ids: list[str]) -> int:
            return len(ids)

        def remove(self, campaign_id: str, source: str | None = None, dest: str | None = None) -> int:
            return 0

        def submit_many(self, specs: list) -> list:
            return []

    again: list[int] = []
    follow = run_tick(
        config,
        build_plan(config),
        Keep(),
        state,
        NOW + 1,
        lambda source, dest, index: _record(again, config, source, dest, index),
    ).actions[0]
    assert again == [0]
    assert follow.job_indexes == (0,)


def test_a_rate_change_leaves_a_stopped_cell_stopped(tmp_path: Path) -> None:
    other = "T1_US_FNAL"
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        f"source,{DEST},{other}\n{SOURCE},0.2,0.2\n",
        encoding="utf-8",
    )
    config = load_config(
        dump_controller(
            tmp_path / "controller.yaml",
            matrix=matrix,
            plan={"target_rate_gbps": 0.2},
        )
    )
    condor = RecordingCondor()
    condor.jobs = [
        _job(
            0,
            status="Completed",
            exit_code=2,
            remote_wall_s=8.0,
            campaign_id=config.campaign_id,
        ),
        _job(0, id="5.0", status="Running", campaign_id=config.campaign_id),
        _job(
            0,
            id="6.0",
            status="Running",
            dest=other,
            run_id=f"{SOURCE}__{other}",
            job_id=f"{SOURCE}__{other}__0",
            campaign_id=config.campaign_id,
        ),
    ]
    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.1)
    state.stopped[cell_key(SOURCE, DEST)] = "setup exit 2"
    asked: list[tuple[str, int]] = []

    def submit(source: str, dest: str, index: int) -> JobSpec:
        asked.append((dest, index))
        return _slot(config, source, dest, index)

    actions = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        submit,
    ).actions
    stopped = next(action for action in actions if action.dest == DEST)
    healthy = next(action for action in actions if action.dest == other)
    assert asked == [(other, 0)]
    assert stopped.job_indexes == ()
    assert stopped.reason == "stopped"
    assert stopped.stop_reason == "setup exit 2"
    assert state.stopped[cell_key(SOURCE, DEST)] == "setup exit 2"
    assert healthy.reason == "rate"
    assert healthy.job_indexes == (0,)


def test_the_same_rate_leaves_a_live_job_in_place(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.2})
    condor = RecordingCondor()
    condor.jobs = [_job(0, status="Running", campaign_id=config.campaign_id)]
    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.2)
    asked: list[int] = []
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda _source, _dest, index: asked.append(index),
    ).actions[0]
    assert asked == []
    assert action.remove == ()
    assert action.reason == "hold"
    assert state.applied_target_rate_gbps == pytest.approx(0.2)


def test_prom_file_supplies_the_rate_and_finished_files_go(tmp_path: Path) -> None:
    prom = tmp_path / "prom"
    prom.mkdir()
    config = _config(
        tmp_path,
        0.1,
        plan={"target_rate_gbps": 0.1},
        submit={"prom_path": str(prom)},
    )
    job = _job(0, status="Running", campaign_id=config.campaign_id)
    live = prom / f"xrdhover_{job.job_id}.prom"
    live.write_text(
        'xrdhover_achieved_rate_bytes{job_id="j"} 12500000\n'
        'xrdhover_bytes_read_total{job_id="j"} 80\n',
        encoding="utf-8",
    )
    stale = prom / f"xrdhover_{RUN}__x__9.prom"
    stale.write_text('xrdhover_achieved_rate_bytes{job_id="j"} 1\n', encoding="utf-8")
    same_link = prom / f"xrdhover_{RUN}__other__0.prom"
    same_link.write_text('xrdhover_achieved_rate_bytes{job_id="j"} 1\n', encoding="utf-8")
    legacy = prom / f"xrdhover_{RUN}__9.prom"
    legacy.write_text('xrdhover_achieved_rate_bytes{job_id="j"} 1\n', encoding="utf-8")
    other = prom / "xrdhover_T2_US_UCSD__T1_DE_KIT__0.prom"
    other.write_text('xrdhover_achieved_rate_bytes{job_id="j"} 1\n', encoding="utf-8")
    condor = RecordingCondor()
    condor.jobs = [job]
    state = LoopState(
        started_at=NOW,
        applied_target_rate_gbps=0.1,
        prom_job_ids=[f"{RUN}__9"],
    )
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda *_args: None,
    ).actions[0]
    assert action.achieved_gbps == pytest.approx(0.1)
    assert action.reason == "hold"
    assert live.is_file()
    assert not stale.exists()
    assert not legacy.exists()
    assert same_link.is_file()
    assert other.is_file()


def test_a_failed_legacy_delete_stays_remembered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    prom = tmp_path / "prom"
    prom.mkdir()
    config = _config(
        tmp_path,
        0.1,
        plan={"target_rate_gbps": 0.1},
        submit={"prom_path": str(prom)},
    )
    legacy_id = f"{RUN}__9"
    legacy = prom / f"xrdhover_{legacy_id}.prom"
    legacy.write_text("x\n", encoding="utf-8")
    real_unlink = Path.unlink
    fail = True

    def unlink(self: Path, *args: object, **kwargs: object) -> None:
        if fail and self.name == legacy.name:
            raise OSError("busy")
        real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", unlink)
    condor = RecordingCondor()
    condor.jobs = [_job(0, status="Running", campaign_id=config.campaign_id)]
    state = LoopState(
        started_at=NOW,
        applied_target_rate_gbps=0.1,
        prom_job_ids=[legacy_id],
    )
    run_tick(config, build_plan(config), condor, state, NOW, lambda *_args: None)
    assert legacy.is_file()
    assert legacy_id in state.prom_job_ids
    fail = False
    run_tick(config, build_plan(config), condor, state, NOW, lambda *_args: None)
    assert not legacy.exists()
    assert legacy_id not in state.prom_job_ids


def _record(asked: list, config, source: str, dest: str, index: int) -> JobSpec:
    asked.append(index)
    return _slot(config, source, dest, index)


def _slot(config, source: str, dest: str, index: int) -> JobSpec:
    return JobSpec(
        executable=Path("run_xrdhover.sh"),
        job_dir=config.home / "run" / "jobs" / f"{source}__{dest}" / str(index) / "1",
        dest=dest,
        source=source,
        campaign_id=config.campaign_id,
        run_id=f"{source}__{dest}",
        job_id=f"{source}__{dest}__{config.campaign_id}__{index}",
        proc_index=index,
        max_wall_time_mins=134,
    )


def test_a_pass_submits_201_slots_as_two_chunks(tmp_path: Path) -> None:
    config = _config(tmp_path, 20.1, plan={"target_rate_gbps": 0.1})
    condor = RecordingCondor()
    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.1)
    run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    )
    assert condor.batch_sizes == [200, 1]
    assert condor.jobs[0].id == "100.0"
    assert condor.jobs[199].id == "100.199"
    assert condor.jobs[200].id == "101.0"
    assert [job.job_id for job in condor.jobs[:2]] == [
        f"{SOURCE}__{DEST}__{config.campaign_id}__0",
        f"{SOURCE}__{DEST}__{config.campaign_id}__1",
    ]
    assert len(state.submit_times) == 201
    assert state.next_index[cell_key(SOURCE, DEST)] == 201


def test_a_rate_handoff_submits_every_chunk_before_removing(tmp_path: Path) -> None:
    config = _config(tmp_path, 40.2, plan={"target_rate_gbps": 0.2})
    condor = RecordingCondor()
    condor.jobs = [_job(0, status="Running", campaign_id=config.campaign_id)]
    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.1)
    order: list[tuple[str, int]] = []
    original_remove = condor.remove_jobs
    original_submit = condor.submit_many

    def remove_jobs(ids: list[str]) -> int:
        order.append(("remove", len(ids)))
        return original_remove(ids)

    def submit_many(specs: list[JobSpec]) -> list:
        order.append(("submit", len(specs)))
        return original_submit(specs)

    condor.remove_jobs = remove_jobs  # type: ignore[method-assign]
    condor.submit_many = submit_many  # type: ignore[method-assign]
    run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    )
    assert order == [("submit", 200), ("submit", 1), ("remove", 1)]
    assert state.reset_ids[0].id == "1.0"


def test_a_failed_later_chunk_leaves_the_first_chunk_queued(tmp_path: Path) -> None:
    config = _config(tmp_path, 40.2, plan={"target_rate_gbps": 0.2})

    class SecondFails(RecordingCondor):
        def __init__(self) -> None:
            super().__init__()
            self.remove_calls = 0

        def submit_many(self, specs: list[JobSpec]) -> list:
            if self.batch_sizes:
                raise CondorError("second chunk")
            return super().submit_many(specs)

        def remove_jobs(self, ids: list[str]) -> int:
            self.remove_calls += 1
            return super().remove_jobs(ids)

    condor = SecondFails()
    condor.jobs = [_job(0, status="Running", campaign_id=config.campaign_id)]
    state = LoopState(started_at=NOW, applied_target_rate_gbps=0.1)
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    ).actions[0]
    assert action.reason == "submit-failed"
    assert action.submit_n == 200
    queued = condor.query(config.campaign_id)
    # Index 0 landed in the first chunk, so the job it replaces may go.
    assert condor.remove_calls == 1
    assert "1.0" not in {job.id for job in queued}
    landed = {job.job_id for job in queued}
    assert f"{SOURCE}__{DEST}__{config.campaign_id}__199" in landed
    assert f"{SOURCE}__{DEST}__{config.campaign_id}__200" not in landed
    assert len(state.submit_times) == 200
    assert state.next_index[cell_key(SOURCE, DEST)] == 200




OTHER = "T1_US_FNAL"


def _two_cells(tmp_path: Path, rate: str = "0.2", target: float = 0.1):
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        f"source,{DEST},{OTHER}\n{SOURCE},{rate},{rate}\n", encoding="utf-8"
    )
    return load_config(
        dump_controller(
            tmp_path / "controller.yaml",
            matrix=matrix,
            plan={"target_rate_gbps": target},
        )
    )


def _applied(rate: float) -> LoopState:
    return LoopState(started_at=NOW, applied_target_rate_gbps=rate)


def test_a_few_setup_failures_do_not_stop_a_running_cell(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    bad = _job(3, status="Completed", exit_code=2, remote_wall_s=8.0)
    jobs = [_job(i, status="Running") for i in range(3)] + [bad]
    action = _tick(config, jobs, _applied(0.1))[0]
    assert action.reason == "replenish"
    assert action.job_indexes == (3,)
    assert action.remove == ()


def test_setup_failures_with_nothing_running_stop_the_cell(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    jobs = [_job(i, status="Completed", exit_code=2) for i in range(4)]
    action = _tick(config, jobs, _applied(0.1))[0]
    assert action.reason == "setup"
    assert action.submit_n == 0


@pytest.mark.parametrize(
    "error", [ResolveError("no RSE"), RenderError("empty"), SubmitError("bad")]
)
def test_a_cell_that_cannot_be_written_does_not_stop_the_others(
    tmp_path: Path, error: Exception
) -> None:
    config = _two_cells(tmp_path)
    condor = RecordingCondor()

    def submit(source: str, dest: str, index: int) -> JobSpec:
        if dest == DEST:
            raise error
        return _slot(config, source, dest, index)

    actions = run_tick(config, build_plan(config), condor, _applied(0.1), NOW, submit).actions
    by_dest = {action.dest: action for action in actions}
    assert by_dest[DEST].reason == "submit-failed"
    assert by_dest[DEST].submit_n == 0
    assert by_dest[OTHER].reason == "replenish"
    assert [job.dest for job in condor.jobs] == [OTHER, OTHER]


def test_a_cell_the_submit_file_rejects_does_not_stop_its_chunk(tmp_path: Path) -> None:
    config = _two_cells(tmp_path)

    class Strict(RecordingCondor):
        def submit_many(self, specs: list[JobSpec]) -> list:
            if any(spec.dest == DEST for spec in specs):
                raise JdlError("bad row")
            return super().submit_many(specs)

    condor = Strict()
    run_tick(
        config,
        build_plan(config),
        condor,
        _applied(0.1),
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    )
    assert [job.dest for job in condor.jobs] == [OTHER, OTHER]


def test_a_refused_chunk_does_not_stop_the_next(tmp_path: Path) -> None:
    config = _config(tmp_path, 20.1, plan={"target_rate_gbps": 0.1})

    class FirstFails(RecordingCondor):
        calls = 0

        def submit_many(self, specs: list[JobSpec]) -> list:
            self.calls += 1
            if self.calls == 1:
                raise CondorError("refused")
            return super().submit_many(specs)

    condor = FirstFails()
    state = _applied(0.1)
    action = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    ).actions[0]
    assert action.job_indexes == (200,)
    assert len(state.submit_times) == 1


def test_a_failed_remove_does_not_stop_the_submit(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.1})

    class NoRemove(RecordingCondor):
        def remove_jobs(self, ids: list[str]) -> int:
            raise CondorError("condor_rm failed")

    condor = NoRemove()
    condor.jobs = [_job(5, status="Running", campaign_id=config.campaign_id)]
    asked: list[int] = []
    run_tick(
        config,
        build_plan(config),
        condor,
        _applied(0.1),
        NOW,
        lambda source, dest, index: _record(asked, config, source, dest, index),
    )
    assert asked == [0]


def _known(config, slices: int):
    return [
        replace(cell, lists_known=True, file_slices=((0,),) * slices)
        for cell in build_plan(config)
    ]


def test_a_rate_change_keeps_old_jobs_until_their_lists_are_ready(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.2})
    condor = RecordingCondor()
    # Four jobs at 0.1. The new X is two.
    condor.jobs = [
        _job(i, status="Running", campaign_id=config.campaign_id) for i in range(4)
    ]
    old = [job.id for job in condor.jobs]
    state = _applied(0.1)

    def submit(source: str, dest: str, index: int) -> JobSpec:
        return _slot(config, source, dest, index)

    first = run_tick(config, _known(config, 0), condor, state, NOW, submit).actions[0]
    assert first.submit_n == 0
    assert first.remove == ()
    assert [job.id for job in condor.jobs] == old

    second = run_tick(config, _known(config, 1), condor, state, NOW, submit).actions[0]
    assert second.job_indexes == (0,)
    assert second.remove == (old[0],)

    third = run_tick(config, _known(config, 2), condor, state, NOW, submit).actions[0]
    assert third.job_indexes == (1,)
    assert set(third.remove) == set(old[1:])

    run_tick(config, _known(config, 2), condor, state, NOW, submit)
    assert state.applied_target_rate_gbps == pytest.approx(0.2)
    assert len(condor.jobs) == 2


def test_a_rate_change_keeps_the_old_job_when_its_submit_fails(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.2})
    condor = RecordingCondor()
    condor.jobs = [_job(0, status="Running", campaign_id=config.campaign_id)]

    def submit(source: str, dest: str, index: int) -> JobSpec:
        raise ResolveError("no RSE")

    action = run_tick(
        config, build_plan(config), condor, _applied(0.1), NOW, submit
    ).actions[0]
    assert action.reason == "submit-failed"
    assert action.remove == ()
    assert len(condor.jobs) == 1
