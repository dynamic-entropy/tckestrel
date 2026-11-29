"""Delay-aware tick: fake Condor + fake Prom."""

from pathlib import Path

import pytest

from helpers import dump_controller, write_link_campaign
from tckestrel.cli import build_parser
from tckestrel.backends.condor import RecordingCondor
from tckestrel.scheduler import JobRecord
from tckestrel.config import load_config
from tckestrel.loop import (
    CellAction,
    LinkRate,
    LoopState,
    cell_key,
    commit_state,
    encode_loop_metrics,
    plan_tick,
    rates_from_exposition,
    run_tick,
)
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
    loop: dict | None = None,
    filelists: Path | None = None,
):
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(f"source,{DEST}\n{SOURCE},{rate_gbps}\n", encoding="utf-8")
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        filelists_dir=filelists,
        plan=plan,
        loop=loop,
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


def _tick(config, jobs, state, scraped, now=NOW):
    cells = build_plan(config)
    return plan_tick(cells, jobs, config, state, now, scraped)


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


def test_loop_parser_accepts_once() -> None:
    args = build_parser().parse_args(["loop", "-c", "controller.yaml", "--once"])
    assert args.command == "loop"
    assert args.once is True
    assert args.interval is None
    assert args.background is False


def test_loop_parser_accepts_background() -> None:
    args = build_parser().parse_args(
        ["loop", "-c", "controller.yaml", "--background"]
    )
    assert args.background is True
    assert args.loop_status is False
    assert args.loop_stop is False


def test_cern_ral_five_thousand_idle_holds_for_three_ticks(tmp_path: Path) -> None:
    """500 Gbps CERN→RAL, N=5000. Idle is in-flight: achieved 0 must not add jobs."""
    config = _config(
        tmp_path,
        500.0,
        plan={"max_job_rate_gbps": 0.1, "min_jobs_per_cell": 1},
        loop={
            "max_idle_jobs_per_cell": 5000,
            "max_idle_jobs_per_dest": 5000,
            "max_jobs_per_dest": 5000,
            "max_jobs_global": 5000,
            "submits_per_minute": 5000,
            "ramp_jobs_per_tick": 100,
        },
    )
    cells = build_plan(config)
    assert cells[0].n_jobs == 5000
    assert cells[0].job_rate_gbps == pytest.approx(0.1)
    assert cells[0].rate_gbps == pytest.approx(500.0)

    jobs = [_job(index) for index in range(5000)]
    state = LoopState(started_at=NOW - 10)
    scraped = {RUN: LinkRate(achieved_bps=0.0, n_series=0)}
    for tick in range(3):
        actions = plan_tick(cells, jobs, config, state, NOW + tick, scraped)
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


def test_idle_cap_blocks_submit_while_achieved_is_zero(tmp_path: Path) -> None:
    config = _config(
        tmp_path,
        1.0,
        plan={"max_job_rate_gbps": 0.1, "min_jobs_per_cell": 1},
        loop={"max_idle_jobs_per_cell": 4, "ramp_jobs_per_tick": 10},
    )
    jobs = [_job(index) for index in range(4)]
    actions = _tick(config, jobs, LoopState(started_at=NOW), {RUN: LinkRate(0.0, 0)})
    action = actions[0]
    assert action.n_target == 10
    assert action.n_idle == 4
    assert action.submit_n == 0
    assert action.reason == "idle-cap"


def test_default_dest_cap_stops_a_five_thousand_job_ramp(tmp_path: Path) -> None:
    """Defaults stop at 50 jobs/dest. The 5k challenge has to raise that cap."""
    config = _config(
        tmp_path,
        500.0,
        plan={"max_job_rate_gbps": 0.1, "min_jobs_per_cell": 1},
        loop={
            "ramp_jobs_per_tick": 100,
            "submits_per_minute": 200,
            "max_idle_jobs_per_cell": 5000,
            "max_idle_jobs_per_dest": 5000,
        },
    )
    state = LoopState(started_at=NOW)
    scraped = {RUN: LinkRate(0.0, 0)}
    first = _tick(config, [], state, scraped)[0]
    assert first.submit_n == 50
    assert first.n_target == 5000
    jobs = [_job(index) for index in range(50)]
    second = _tick(config, jobs, state, scraped)[0]
    assert second.submit_n == 0
    assert second.reason == "job-cap"


def test_replenish_asks_for_the_next_job_index(tmp_path: Path) -> None:
    config = _config(
        tmp_path,
        1.0,
        plan={"max_job_rate_gbps": 0.1, "min_jobs_per_cell": 1},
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
        scraped={RUN: LinkRate(achieved_bps=9 * slice_bps, n_series=9)},
    )
    assert actions[0].reason == "replenish"
    assert actions[0].submit_n == 1
    assert asked == [9]
    assert state.next_index[cell_key(SOURCE, DEST)] == 10


def test_exit_one_is_not_replaced(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"max_job_rate_gbps": 0.1})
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
        {RUN: LinkRate(3 * slice_bps, 3)},
    )[0]
    assert action.n_target == 4
    assert action.submit_n == 0
    assert action.remove == ()


def test_finished_job_is_replenished(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"max_job_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(i, status="Running", chirp_achieved_rate=slice_bps, chirp_sessions_ok=2)
        for i in range(3)
    ]
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
        {RUN: LinkRate(3 * slice_bps, 3)},
    )[0]
    assert action.submit_n == 1
    assert action.job_indexes == (3,)
    assert action.reason == "replenish"


def test_setup_exit_stops_the_cell(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.4, plan={"max_job_rate_gbps": 0.1})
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
        scraped={RUN: LinkRate(0.0, 0)},
    )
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
        scraped={RUN: LinkRate(0.0, 0)},
    )
    assert again[0].reason == "stopped"
    assert again[0].submit_n == 0


def test_blackhole_is_removed_and_not_replaced(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"max_job_rate_gbps": 0.1})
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
        {RUN: LinkRate(9 * slice_bps, n_series=9)},
    )[0]
    assert action.remove == ("10.0",)
    assert action.submit_n == 0


def test_young_job_is_not_a_blackhole(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.1, plan={"max_job_rate_gbps": 0.1})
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
        {RUN: LinkRate(0.0, 1)},
    )[0]
    assert action.remove == ()
    assert action.submit_n == 0


def test_dest_mismatch_is_removed_after_grace(tmp_path: Path) -> None:
    config = _config(tmp_path, 0.2, plan={"max_job_rate_gbps": 0.1})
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
        {RUN: LinkRate(2 * slice_bps, 2)},
    )[0]
    assert action.remove == ("2.0",)
    assert action.submit_n == 0


def test_undershoot_adds_jobs_inside_ramp(tmp_path: Path) -> None:
    config = _config(
        tmp_path,
        1.0,
        plan={"max_job_rate_gbps": 0.1},
        loop={"ramp_jobs_per_tick": 10, "max_idle_jobs_per_cell": 10},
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
        {RUN: LinkRate(10 * half, n_series=10)},
    )[0]
    assert action.credited_gbps == pytest.approx(0.5)
    assert action.reason == "undershoot"
    assert action.submit_n == 5


def test_uncapped_full_n_does_not_undershoot(tmp_path: Path) -> None:
    """Uncapped N is fixed. A low achieved rate is not a reason to add jobs."""
    config = _config(
        tmp_path,
        1.0,
        plan={"uncapped": True, "min_jobs_per_cell": 10},
        loop={"ramp_jobs_per_tick": 10, "max_idle_jobs_per_cell": 10},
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
        {RUN: LinkRate(10 * half, n_series=10)},
    )[0]
    assert action.n_target == 10
    assert action.credited_gbps == pytest.approx(0.5)
    assert action.submit_n == 0
    assert action.reason == "hold"


def test_deadband_does_not_add_when_rate_is_close(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"max_job_rate_gbps": 0.1})
    near = _gbps_bps(0.098)
    jobs = [
        _job(index, status="Running", chirp_achieved_rate=near, chirp_sessions_ok=2)
        for index in range(10)
    ]
    action = _tick(
        config,
        jobs,
        LoopState(started_at=NOW),
        {RUN: LinkRate(10 * near, n_series=10)},
    )[0]
    assert action.submit_n == 0
    assert action.reason == "hold"


def test_rising_errors_block_replenish_until_they_stop_rising(tmp_path: Path) -> None:
    config = _config(tmp_path, 1.0, plan={"max_job_rate_gbps": 0.1})
    slice_bps = _gbps_bps(0.1)
    jobs = [
        _job(index, status="Running", chirp_achieved_rate=slice_bps, chirp_sessions_ok=2)
        for index in range(9)
    ]
    state = LoopState(started_at=NOW)
    scraped = {RUN: LinkRate(9 * slice_bps, n_series=9, errors=4)}
    first = _tick(config, jobs, state, scraped)[0]
    assert first.submit_n == 0
    assert first.reason == "errors"
    commit_state(state, [first], NOW)
    second = _tick(config, jobs, state, scraped)[0]
    assert second.reason == "replenish"
    assert second.submit_n == 1


def test_shortfall_blocks_recycle_until_ttl(tmp_path: Path) -> None:
    campaign = write_link_campaign(
        tmp_path,
        source=SOURCE,
        dest=DEST,
        rate_gbps=0.4,
        shortfall=True,
    )
    config = _config(
        tmp_path,
        0.4,
        plan={"max_job_rate_gbps": 0.1},
        filelists=campaign,
        loop={"recycle_lfn_after_s": 7200, "ramp_jobs_per_tick": 4},
    )
    early = _tick(config, [], LoopState(started_at=NOW), {RUN: LinkRate(0.0, 0)}, now=NOW + 10)[0]
    assert early.reason == "recycle"
    assert early.submit_n == 0
    later = _tick(
        config,
        [],
        LoopState(started_at=NOW),
        {RUN: LinkRate(0.0, 0)},
        now=NOW + 7200,
    )[0]
    assert later.reason == "replenish"
    assert later.submit_n == 4


def test_unique_files_replenish_without_waiting(tmp_path: Path) -> None:
    campaign = write_link_campaign(
        tmp_path,
        source=SOURCE,
        dest=DEST,
        rate_gbps=0.4,
        shortfall=False,
    )
    config = _config(
        tmp_path,
        0.4,
        plan={"max_job_rate_gbps": 0.1},
        filelists=campaign,
    )
    action = _tick(config, [], LoopState(started_at=NOW), {RUN: LinkRate(0.0, 0)})[0]
    assert action.reason == "replenish"
    assert action.submit_n == 1


def test_prom_ignores_stale_series() -> None:
    body = "\n".join(
        [
            'xrdhover_achieved_rate_bytes{src_dst="T2_CH_CERN__T1_UK_RAL",job_id="live"} 12500000',
            'xrdhover_push_time_seconds{src_dst="T2_CH_CERN__T1_UK_RAL",job_id="live"} 1000',
            'xrdhover_errors_total{src_dst="T2_CH_CERN__T1_UK_RAL",job_id="live"} 2',
            'xrdhover_achieved_rate_bytes{src_dst="T2_CH_CERN__T1_UK_RAL",job_id="stale"} 999',
            'xrdhover_push_time_seconds{src_dst="T2_CH_CERN__T1_UK_RAL",job_id="stale"} 100',
        ]
    )
    rates = rates_from_exposition(body, now=1000, freshness_s=120)
    assert rates[RUN].n_series == 1
    assert rates[RUN].achieved_bps == pytest.approx(12_500_000)
    assert rates[RUN].errors == 2
