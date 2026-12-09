"""Delay-aware tick: fake Condor and chirp ClassAds."""

from pathlib import Path

import pytest

from helpers import dump_controller, write_link_campaign
from tckestrel.backends.condor import RecordingCondor
from tckestrel.scheduler import JobRecord
from tckestrel.config import load_config
from tckestrel.controller import (
    CellAction,
    LoopState,
    cell_key,
    commit_state,
    plan_tick,
)
from tckestrel.metrics import encode_loop_metrics, write_tick_metrics
from tckestrel.run import run_tick
from tckestrel.plan import build_plan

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

    state = LoopState(started_at=NOW)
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
    state = LoopState(started_at=NOW)
    tick = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda *_args: None,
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

    action = run_tick(
        config,
        build_plan(config),
        SplitCondor(),
        LoopState(started_at=NOW),
        NOW,
        lambda *_args: None,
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
    state = LoopState(started_at=NOW - 100)

    actions = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda _source, _dest, index: asked.append(index),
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
    state = LoopState(started_at=NOW)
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
        LoopState(started_at=NOW),
        NOW,
        lambda source, dest, index: None,
    )
    assert condor.removed
    assert "T1_US_FNAL" in condor.removed[0]
    assert "T2_CH_CERN" in condor.removed[0]


