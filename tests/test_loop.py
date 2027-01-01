"""Delay-aware tick: fake Condor. Rates come from .prom files."""

import json
from dataclasses import replace
from pathlib import Path

import pytest

from helpers import dump_controller, write_link_campaign
from tckestrel.backends.condor import CondorError, CondorTimeout, RecordingCondor
from tckestrel.scheduler import JobRecord, JobSpec
from tckestrel.config import load_config
from tckestrel.controller import (
    CellAction,
    LoopState,
    SetupStop,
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
        "job_id": f"{RUN}__x__{index}",
    }
    fields.update(overrides)
    return JobRecord(**fields)  # type: ignore[arg-type]


def _tick(config, jobs, state):
    cells = build_plan(config)
    return plan_tick(cells, jobs, state, NOW)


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
        LoopState(started_at=NOW),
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
        actions = plan_tick(cells, jobs, state, NOW)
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
            glidein_site=DEST,
        )
        for index in range(9)
    ]
    condor = RecordingCondor()
    condor.jobs = list(jobs)
    asked: list[int] = []
    state = LoopState(started_at=NOW - 100)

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
        _job(i, status="Running", chirp_achieved_rate=slice_bps)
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


def test_low_chirp_rate_does_not_remove_the_job(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"target_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(
            index,
            status="Running",
            chirp_achieved_rate=slice_bps,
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


def _failing_jobs(n_failing: int, n_jobs: int, errors: int = 4) -> list[JobRecord]:
    return [
        _job(
            index,
            status="Running",
            chirp_achieved_rate=_gbps_bps(0.1),
            chirp_sessions_ok=2,
            chirp_sessions_fail=errors if index < n_failing else 0,
            chirp_errors_total=errors if index < n_failing else 0,
        )
        for index in range(n_jobs)
    ]


def test_mostly_failing_link_blocks_replenish_until_errors_stop_rising(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 1.0, plan={"target_rate_gbps": 0.1})
    jobs = _failing_jobs(5, 9)
    state = LoopState(started_at=NOW)
    first = _tick(config, jobs, state)[0]
    assert first.submit_n == 0
    assert first.reason == "errors"
    commit_state(state, [first], NOW)
    second = _tick(config, jobs, state)[0]
    assert second.reason == "replenish"
    assert second.submit_n == 1


@pytest.mark.parametrize("n_failing", [1, 4])
def test_minority_of_failing_jobs_does_not_block_replenish(
    tmp_path: Path, n_failing: int
) -> None:
    config = _config(tmp_path, 1.0, plan={"target_rate_gbps": 0.1})
    state = LoopState(started_at=NOW)
    for errors in (100_000, 200_000):
        action = _tick(config, _failing_jobs(n_failing, 8, errors), state)[0]
        assert action.reason == "replenish"
        assert action.submit_n == 2
        commit_state(state, [action], NOW)


def test_occasional_errors_on_every_job_do_not_block_replenish(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"target_rate_gbps": 0.1})
    action = _tick(config, _failing_jobs(8, 8, errors=1), LoopState(started_at=NOW))[0]
    assert action.reason == "replenish"
    assert action.submit_n == 2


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
        _job(0, status="Running", chirp_achieved_rate=rate),
        _job(1, status="Running", chirp_achieved_rate=rate),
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
    condor.jobs = [
        _job(0, status="Running", campaign_id=config.campaign_id, rate_gbps=0.1)
    ]
    state = LoopState(started_at=NOW)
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
    assert action.replaced == ("1.0",)
    assert order == ["submit", "remove"]
    assert len(dirs) == 1
    assert dirs[0] == legacy / "1"
    assert marker.read_text(encoding="utf-8") == "old\n"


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


def test_pending_release_blocks_its_index_until_the_job_leaves(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.2})
    held = _job(0, status="Running", campaign_id=config.campaign_id, rate_gbps=0.1)
    condor = RecordingCondor()
    condor.jobs = [held]
    state = LoopState(
        started_at=NOW,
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
    assert action.n_remove == 0

    condor.jobs = []
    state.pending_release = []
    condor.jobs = [
        _job(
            1,
            id="8.0",
            status="Running",
            campaign_id=config.campaign_id,
            rate_gbps=0.1,
        ),
        _job(
            1,
            id="7.0",
            status="Idle",
            campaign_id=config.campaign_id,
            rate_gbps=0.2,
        ),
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
    assert follow.replaced == ("8.0",)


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
        _job(
            0,
            id="5.0",
            status="Running",
            campaign_id=config.campaign_id,
            rate_gbps=0.1,
        ),
        _job(
            0,
            id="6.0",
            status="Running",
            dest=other,
            run_id=f"{SOURCE}__{other}",
            job_id=f"{SOURCE}__{other}__0",
            rate_gbps=0.1,
            campaign_id=config.campaign_id,
        ),
    ]
    state = LoopState(started_at=NOW)
    state.stopped[cell_key(SOURCE, DEST)] = SetupStop("setup exit 2", NOW - 60)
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
    assert stopped.reason == "setup"
    assert stopped.stop_reason == "setup exit 2"
    assert stopped.replaced == ()
    assert state.stopped[cell_key(SOURCE, DEST)] == SetupStop("setup exit 2", NOW - 60)
    assert healthy.reason == "rate"
    assert healthy.job_indexes == (0,)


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
    other = prom / "xrdhover_T2_US_UCSD__T1_DE_KIT__0.prom"
    other.write_text('xrdhover_achieved_rate_bytes{job_id="j"} 1\n', encoding="utf-8")
    condor = RecordingCondor()
    condor.jobs = [job]
    state = LoopState(started_at=NOW)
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
    assert same_link.is_file()
    assert other.is_file()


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
        rate_gbps=config.plan.target_rate_gbps,
        proc_index=index,
        max_wall_time_mins=134,
    )


def test_a_pass_submits_201_slots_as_two_chunks(tmp_path: Path) -> None:
    config = _config(tmp_path, 20.1, plan={"target_rate_gbps": 0.1})
    condor = RecordingCondor()
    state = LoopState(started_at=NOW)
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
    condor.jobs = [
        _job(0, status="Running", campaign_id=config.campaign_id, rate_gbps=0.1)
    ]
    state = LoopState(started_at=NOW)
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
    condor.jobs = [
        _job(0, status="Running", campaign_id=config.campaign_id, rate_gbps=0.1)
    ]
    state = LoopState(started_at=NOW)
    tick = run_tick(
        config,
        build_plan(config),
        condor,
        state,
        NOW,
        lambda source, dest, index: _slot(config, source, dest, index),
    )
    assert tick.errors == [f"{SOURCE},{DEST}: submit failed: second chunk"]
    queued = condor.query(config.campaign_id)
    # Index 0 has its new job, so the old one is gone.
    assert condor.remove_calls == 1
    assert "1.0" not in {job.id for job in queued}
    landed = {job.job_id for job in queued}
    assert f"{SOURCE}__{DEST}__{config.campaign_id}__199" in landed
    assert f"{SOURCE}__{DEST}__{config.campaign_id}__200" not in landed
    assert len(state.submit_times) == 200
    assert state.next_index[cell_key(SOURCE, DEST)] == 200


def _read_nothing(index: int, ended: float) -> JobRecord:
    return _job(
        index,
        status="Completed",
        exit_code=3,
        remote_wall_s=610.0,
        completion_date=int(ended),
    )


def test_an_index_that_read_nothing_waits_before_it_runs_again(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.3, plan={"target_rate_gbps": 0.1})
    running = [_job(index, status="Running") for index in (0, 1)]
    state = LoopState(started_at=NOW)
    (action,) = _tick(config, [*running, _read_nothing(2, NOW - 899)], state)
    assert (action.reason, action.job_indexes, action.stop_reason) == ("no-reads", (), "")
    (action,) = _tick(config, [*running, _read_nothing(2, NOW - 900)], state)
    assert (action.reason, action.job_indexes) == ("replenish", (2,))


def test_a_waiting_index_does_not_hold_the_others(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.3, plan={"target_rate_gbps": 0.1})
    state = LoopState(started_at=NOW)
    (action,) = _tick(config, [_read_nothing(1, NOW - 60)], state)
    assert (action.reason, action.job_indexes) == ("replenish", (0, 2))


def test_only_the_jobs_with_the_wrong_rate_are_replaced(tmp_path: Path) -> None:
    # 1.0 Gbps is two jobs at 0.4 and two at 0.1.
    config = _config(
        tmp_path, 1.0, plan={"target_rate_gbps": 0.1, "rate_sets": {"rest": [0.4, 0.1]}}
    )
    (cell,) = build_plan(config)
    assert cell.job_rates == (0.4, 0.4, 0.1, 0.1)
    # The link had 1.5 Gbps before: three jobs at 0.4 and three at 0.1.
    jobs = [
        _job(index, status="Running", rate_gbps=0.4 if index < 3 else 0.1)
        for index in range(6)
    ]
    (action,) = _tick(config, jobs, LoopState(started_at=NOW))
    assert action.replaced == ("3.0",)
    assert action.job_indexes == (2,)
    assert action.remove == ("5.0", "6.0")
    assert action.n_remove == 3


def test_a_lost_state_file_replaces_nothing(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.3, plan={"target_rate_gbps": 0.1})
    # The last one is from before the rate was written on the job.
    jobs = [
        _job(index, status="Running", rate_gbps=rate)
        for index, rate in enumerate((0.1, 0.1, None))
    ]
    (action,) = _tick(config, jobs, LoopState(started_at=NOW))
    assert (action.reason, action.job_indexes, action.n_remove) == ("hold", (), 0)


def test_a_replacement_and_a_free_index_go_in_one_pass(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    jobs = [
        _job(0, status="Idle", rate_gbps=0.2),
        _job(1, status="Held", rate_gbps=0.2),
    ]
    (action,) = _tick(config, jobs, LoopState(started_at=NOW))
    assert action.reason == "rate"
    assert action.job_indexes == (0, 1, 2, 3)
    assert action.replaced == ("1.0", "2.0")


def test_a_wrong_rate_stays_while_its_index_has_no_list(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.2, plan={"target_rate_gbps": 0.1})
    (cell,) = build_plan(config)
    cell = replace(cell, lists_known=True, file_slices=((0,),))
    jobs = [_job(index, status="Running", rate_gbps=0.2) for index in (0, 1)]
    (action,) = plan_tick([cell], jobs, LoopState(started_at=NOW), NOW)
    assert action.replaced == ("1.0",)
    assert action.job_indexes == (0,)


def _broken(index: int, ended: float, **overrides: object) -> JobRecord:
    fields: dict[str, object] = {
        "id": f"9{index}.{int(NOW - ended)}",
        "status": "Completed",
        "exit_code": 127,
        "remote_wall_s": 8.0,
        "completion_date": int(ended),
        "remote_host": f"slot1@wn{index}.example",
    }
    return _job(index, **{**fields, **overrides})


def _running(index: int, started: float) -> JobRecord:
    return _job(
        index,
        status="Running",
        job_start_date=int(started),
        remote_host=f"slot1@good{index}.example",
    )


def _hundred(tmp_path: Path):
    return _config(tmp_path, 10, plan={"target_rate_gbps": 0.1})


def test_one_bad_job_among_a_hundred_costs_one_job(tmp_path: Path) -> None:
    jobs = [_running(index, NOW - 5000) for index in range(1, 100)]
    state = LoopState(started_at=NOW)
    (action,) = _tick(_hundred(tmp_path), [*jobs, _broken(0, NOW - 5)], state)
    assert (action.reason, action.job_indexes) == ("replenish", (0,))
    assert (action.remove, action.stop_reason) == ((), "")


def test_one_bad_worker_does_not_stop_a_link(tmp_path: Path) -> None:
    jobs = [_running(index, NOW - 300) for index in range(20, 100)]
    bad = [_broken(i, NOW - 5, remote_host=f"slot{i}@wn.example") for i in range(20)]
    state = LoopState(started_at=NOW)
    (action,) = _tick(_hundred(tmp_path), [*jobs, *bad], state)
    assert (action.stop_reason, action.job_indexes) == ("", tuple(range(20)))


def test_one_bad_file_list_waits_and_does_not_stop_a_link(tmp_path: Path) -> None:
    jobs = [_running(index, NOW - 5000) for index in range(1, 100)]
    bad = [
        _broken(0, NOW - 60 * n, remote_host=f"slot1@wn{n}.example") for n in (1, 2, 3)
    ]
    state = LoopState(started_at=NOW)
    (action,) = _tick(_hundred(tmp_path), [*jobs, *bad], state)
    assert (action.reason, action.job_indexes) == ("setup-wait", ())
    assert action.stop_reason == ""


def test_a_broken_link_keeps_running_jobs_and_drops_idle_ones(tmp_path: Path) -> None:
    # The old jobs run with the files from before an edit.
    old = [_running(index, NOW - 5000) for index in range(90)]
    bad = [_broken(index, NOW - 5) for index in range(90, 95)]
    idle = _job(95)
    state = LoopState(started_at=NOW)
    (action,) = _tick(_hundred(tmp_path), [*old, *bad, idle], state)
    assert (action.reason, action.job_indexes) == ("setup", ())
    assert action.remove == (idle.id,)
    assert action.stop_reason == "setup exit 127 (5 jobs, 5 workers)"
    commit_state(state, [action], NOW)
    saved = LoopState.from_json(json.loads(json.dumps(state.to_json())), NOW)
    assert saved.stopped == {cell_key(SOURCE, DEST): SetupStop(action.stop_reason, NOW)}


def test_a_site_with_one_worker_can_stop(tmp_path: Path) -> None:
    host = "slot1@only.example"
    bad = [_broken(index, NOW - 5, remote_host=host) for index in range(10)]
    state = LoopState(started_at=NOW)
    (action,) = _tick(_hundred(tmp_path), bad[:9], state)
    assert action.reason == "replenish"
    (action,) = _tick(_hundred(tmp_path), bad, state)
    assert action.reason == "setup"


def _stopped(since: float) -> LoopState:
    state = LoopState(started_at=NOW)
    state.stopped[cell_key(SOURCE, DEST)] = SetupStop("setup exit 127", since)
    return state


def test_a_stopped_link_waits_even_when_its_queue_is_empty(tmp_path: Path) -> None:
    (action,) = _tick(_hundred(tmp_path), [], _stopped(NOW - 899))
    assert (action.reason, action.job_indexes) == ("setup", ())


def test_three_probes_go_out_after_the_wait(tmp_path: Path) -> None:
    config = _hundred(tmp_path)
    old = [_running(index, NOW - 5000) for index in range(5)]
    state = _stopped(NOW - 900)
    state.next_index[cell_key(SOURCE, DEST)] = 98
    (action,) = _tick(config, old, state)
    assert (action.reason, action.job_indexes) == ("setup-probe", (5, 98, 99))
    probes = [_job(5), _running(98, NOW - 30)]
    (action,) = _tick(config, [*old, *probes], state)
    assert (action.reason, action.job_indexes, action.remove) == ("setup-probe", (99,), ())


def test_a_probe_that_survives_refills_the_link(tmp_path: Path) -> None:
    config = _hundred(tmp_path)
    state = _stopped(NOW - 1000)
    probes = [_running(0, NOW - 90), _broken(1, NOW - 80), _broken(2, NOW - 80)]
    (action,) = _tick(config, probes, state)
    assert (action.reason, action.submit_n, action.stop_reason) == ("replenish", 99, "")
    commit_state(state, [action], NOW)
    assert state.stopped == {}


@pytest.mark.parametrize("held", [False, True])
def test_probes_that_fail_start_the_wait_again(tmp_path: Path, held: bool) -> None:
    config = _hundred(tmp_path)
    state = _stopped(NOW - 1000)
    lost: dict[str, object] = (
        {"status": "Held", "hold_reason": "libssl.so.3: not found"} if held else {}
    )
    probes = [_broken(index, NOW - 80, **lost) for index in range(3)]
    (action,) = _tick(config, probes[:2], state)
    assert (action.reason, action.submit_n) == ("setup-probe", 3)
    (action,) = _tick(config, probes, state)
    assert (action.reason, action.stopped_at) == ("setup", NOW)
    assert len(action.remove) == (3 if held else 0)


def test_a_link_of_one_job_can_stop(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.1, plan={"target_rate_gbps": 0.1})
    bad = [
        _broken(0, NOW - 60 * n, remote_host=f"slot1@wn{n}.example") for n in (1, 2, 3)
    ]
    (action,) = _tick(config, bad[:2], LoopState(started_at=NOW))
    assert action.reason == "replenish"
    (action,) = _tick(config, bad, LoopState(started_at=NOW))
    assert action.reason == "setup"


def test_a_job_held_for_15_minutes_is_replaced(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"target_rate_gbps": 0.1})
    held = {"status": "Held", "hold_reason": "disk full"}
    jobs = [
        _job(0, status_date=int(NOW - 900), hold_reason_code=13, **held),
        _job(1, status_date=int(NOW - 899), hold_reason_code=13, **held),
        # Someone ran condor_hold.
        _job(2, status_date=int(NOW - 9000), hold_reason_code=1, **held),
        _job(3, status="Running"),
    ]
    state = LoopState(started_at=NOW)
    (action,) = _tick(config, jobs, state)
    assert (action.remove, action.job_indexes) == (("1.0",), ())
    (action,) = _tick(config, jobs[1:], state)
    assert (action.remove, action.job_indexes) == ((), (0,))


OTHER = "T1_US_FNAL"


def _two_links(tmp_path: Path, rate_gbps: float = 0.2):
    """Two links of 0.1 Gbps jobs. ``DEST`` is planned first."""
    config = _config(tmp_path, rate_gbps, plan={"target_rate_gbps": 0.1})
    (tmp_path / "matrix.csv").write_text(
        f"source,{OTHER},{DEST}\n{SOURCE},{rate_gbps},{rate_gbps}\n", encoding="utf-8"
    )
    return config


def _pass(config, condor, bad: str = "", error: Exception | None = None):
    """One tick. Writing a job for the dest ``bad`` raises ``error``."""

    def submit(source: str, dest: str, index: int) -> JobSpec:
        if dest == bad and error is not None:
            raise error
        return _slot(config, source, dest, index)

    return run_tick(
        config, build_plan(config), condor, LoopState(started_at=NOW), NOW, submit
    )


@pytest.mark.parametrize("bad, good", [(DEST, OTHER), (OTHER, DEST)])
@pytest.mark.parametrize("error", [RenderError("no list"), OSError("disk"), JdlError("row")])
def test_a_link_that_cannot_be_written_does_not_stop_the_others(
    tmp_path: Path, bad: str, good: str, error: Exception
) -> None:
    condor = RecordingCondor()
    tick = _pass(_two_links(tmp_path), condor, bad, error)
    assert [job.dest for job in condor.jobs] == [good, good]
    by_dest = {action.dest: action for action in tick.actions}
    assert (by_dest[bad].reason, by_dest[bad].submit_n) == ("submit-failed", 0)
    assert (by_dest[good].reason, by_dest[good].submit_n) == ("replenish", 2)
    assert tick.errors == [f"{SOURCE},{bad}: submit failed: {error}"]


def test_a_link_the_submit_file_rejects_does_not_stop_its_chunk(tmp_path: Path) -> None:
    class Strict(RecordingCondor):
        def submit_many(self, specs: list[JobSpec]) -> list:
            if any(spec.dest == OTHER for spec in specs):
                raise JdlError("bad row")
            return super().submit_many(specs)

    condor = Strict()
    tick = _pass(_two_links(tmp_path), condor)
    assert [job.dest for job in condor.jobs] == [DEST, DEST]
    assert tick.errors == [f"{SOURCE},{OTHER}: submit failed: bad row"]


def test_a_stuck_submit_ends_the_pass(tmp_path: Path) -> None:
    """Every further chunk would wait for the whole timeout again."""

    class Stuck(RecordingCondor):
        calls = 0

        def submit_many(self, specs: list[JobSpec]) -> list:
            self.calls += 1
            raise CondorTimeout("stuck")

    condor = Stuck()
    with pytest.raises(CondorTimeout):
        _pass(_two_links(tmp_path, 20.1), condor)
    assert condor.calls == 1


def test_a_failed_remove_does_not_stop_the_submit(tmp_path: Path) -> None:
    class NoRemove(RecordingCondor):
        def remove_jobs(self, ids: list[str]) -> int:
            raise CondorError("denied")

        def remove(self, *args: object, **kwargs: object) -> int:
            raise CondorError("denied")

    config = _two_links(tmp_path)
    condor = NoRemove()
    # An index past X, and a link that left the matrix.
    gone = "T1_DE_KIT"
    condor.jobs = [
        _job(7, campaign_id=config.campaign_id, rate_gbps=0.1),
        _job(0, campaign_id=config.campaign_id, id="9.0", dest=gone,
             job_id=f"{SOURCE}__{gone}__x__0"),
    ]
    tick = _pass(config, condor)
    # The job past X is still queued, so it counts toward the cap of its link.
    assert [job.dest for job in condor.jobs[2:]] == [DEST, OTHER, OTHER]
    assert tick.errors == ["2 links: remove failed: denied"]


def test_a_replaced_job_stays_when_its_replacement_cannot_be_written(
    tmp_path: Path,
) -> None:
    config = _two_links(tmp_path)
    condor = RecordingCondor()
    condor.jobs = [
        _job(index, status="Running", campaign_id=config.campaign_id, rate_gbps=0.05)
        for index in range(2)
    ]
    tick = _pass(config, condor, DEST, RenderError("no list"))
    assert [job.id for job in condor.jobs if job.dest == DEST] == ["1.0", "2.0"]
    assert {action.dest: action.n_remove for action in tick.actions}[DEST] == 0
