import os
import signal
from pathlib import Path

from tckestrel.scheduler import JobRecord
from tckestrel.metrics import (
    MIB,
    campaign_active,
    default_metrics_path,
    encode_metrics,
    inspect_metrics_pid,
    metrics_log_path,
    metrics_pid_path,
    run_metrics_watch,
    stop_metrics_daemon,
    write_metrics_file,
    write_metrics_pid,
)


def _job(**kwargs: object) -> JobRecord:
    fields = {
        "id": "100.0",
        "status": "Idle",
        "dest": "T2_ES_CIEMAT",
        "source": "T2_CH_CERN",
        "campaign_id": "camp",
        "run_id": "T2_CH_CERN__T2_ES_CIEMAT",
        "job_id": "a",
        "request_memory_mb": 1024.0,
        "request_cpus": 1.0,
        "request_disk_kb": 2097152.0,
    }
    fields.update(kwargs)
    return JobRecord(**fields)  # type: ignore[arg-type]


def test_encode_idle_is_not_mismatch_and_skips_usage() -> None:
    text = encode_metrics(
        [_job(glidein_site="T2_IT_Rome")],
        "camp",
    )
    assert (
        'tckestrel_jobs{campaign_id="camp",source="T2_CH_CERN",dest="T2_ES_CIEMAT",status="Idle"} 1'
        in text
    )
    assert "tckestrel_job_dest_mismatch{" not in text
    assert "tckestrel_memory_usage_bytes{" not in text
    assert f'tckestrel_memory_requested_bytes{{campaign_id="camp"}} {1024 * MIB:.0f}' in text
    assert 'tckestrel_cpus_requested{campaign_id="camp"} 1.0' in text
    assert "tckestrel_cpus_usage{" not in text


def test_encode_running_mismatch_and_per_job_usage() -> None:
    jobs = [
        _job(
            id="1.0",
            status="Running",
            glidein_site="T2_ES_CIEMAT",
            memory_usage_mb=200,
            cpus_usage=0.2,
            disk_usage_kb=1000,
        ),
        _job(
            id="2.0",
            status="Running",
            dest="T2_IT_Rome",
            run_id="T2_CH_CERN__T2_IT_Rome",
            job_id="b",
            glidein_site="T1_IT_CNAF",
            memory_usage_mb=412,
            cpus_usage=0.9,
            disk_usage_kb=5000,
        ),
        _job(id="3.0", status="Idle", memory_usage_mb=999, cpus_usage=9, disk_usage_kb=9e9),
    ]
    text = encode_metrics(jobs, "camp")
    assert 'status="Running"} 1' in text
    assert (
        'tckestrel_job_dest_mismatch{campaign_id="camp",dest="T2_IT_Rome",'
        'glidein_site="T1_IT_CNAF"} 1'
    ) in text
    assert "T2_ES_CIEMAT" in text and 'glidein_site="T2_ES_CIEMAT"' not in text
    assert (
        f'tckestrel_memory_usage_bytes{{campaign_id="camp",dest="T2_ES_CIEMAT",'
        f'cluster="1.0"}} {200 * MIB:.0f}'
    ) in text
    assert (
        f'tckestrel_memory_usage_bytes{{campaign_id="camp",dest="T2_IT_Rome",'
        f'cluster="2.0"}} {412 * MIB:.0f}'
    ) in text
    assert 'tckestrel_cpus_usage{campaign_id="camp",dest="T2_ES_CIEMAT",cluster="1.0"} 0.2' in text
    assert 'tckestrel_cpus_usage{campaign_id="camp",dest="T2_IT_Rome",cluster="2.0"} 0.9' in text
    assert f'tckestrel_disk_usage_bytes{{campaign_id="camp",dest="T2_ES_CIEMAT",cluster="1.0"}} {1000 * 1024:.0f}' in text
    assert f'tckestrel_disk_usage_bytes{{campaign_id="camp",dest="T2_IT_Rome",cluster="2.0"}} {5000 * 1024:.0f}' in text
    assert 'tckestrel_cpus_usage{campaign_id="camp"} 0.9' not in text
    assert f'tckestrel_memory_requested_bytes{{campaign_id="camp"}} {1024 * MIB:.0f}' in text


def test_encode_worker_nodes_groups_slots_on_one_host() -> None:
    text = encode_metrics(
        [
            _job(id="1.0", status="Running", remote_host="slot1@wn-a.example"),
            _job(id="2.0", status="Running", remote_host="slot2@wn-a.example"),
            _job(
                id="3.0",
                status="Running",
                dest="T2_IT_Rome",
                remote_host="slot1@wn-b.example",
            ),
            _job(id="4.0", status="Idle", remote_host="slot1@wn-idle.example"),
            _job(id="5.0", status="Running"),
        ],
        "camp",
    )
    assert 'tckestrel_worker_nodes{campaign_id="camp",dest="T2_ES_CIEMAT"} 1' in text
    assert 'tckestrel_worker_nodes{campaign_id="camp",dest="T2_IT_Rome"} 1' in text
    assert (
        'tckestrel_jobs_on_worker{campaign_id="camp",dest="T2_ES_CIEMAT",'
        'machine="wn-a.example"} 2'
    ) in text
    assert (
        'tckestrel_jobs_on_worker{campaign_id="camp",dest="T2_IT_Rome",'
        'machine="wn-b.example"} 1'
    ) in text
    assert "wn-idle" not in text


def test_encode_holds_by_reason() -> None:
    text = encode_metrics(
        [
            _job(status="Held", hold_reason="Error from slot1: job used too much memory"),
            _job(id="2.0", status="Held", hold_reason="Error from slot1: job used too much memory"),
            _job(id="3.0", status="Held"),
        ],
        "camp",
    )
    assert (
        'tckestrel_job_holds{campaign_id="camp",reason="Error from slot1: job used too much memory"} 2'
    ) in text
    assert 'tckestrel_job_holds{campaign_id="camp",reason="unknown"} 1' in text


def test_write_metrics_file_atomic(tmp_path: Path) -> None:
    dest = tmp_path / "alloy" / "tckestrel.prom"
    write_metrics_file(dest, "tckestrel_cpus_requested{campaign_id=\"c\"} 1\n")
    assert dest.read_text(encoding="utf-8").startswith("tckestrel_cpus_requested")
    assert not dest.with_name("tckestrel.prom.tmp").exists()


def test_metrics_log_path() -> None:
    dest = Path("/tmp/alloy/tckestrel.prom")
    assert metrics_log_path(dest) == Path("/tmp/alloy/tckestrel.prom.log")
    assert metrics_pid_path(dest) == Path("/tmp/alloy/tckestrel.prom.pid")


def test_inspect_pid_stopped_running_stale(tmp_path: Path) -> None:
    pid_path = tmp_path / "tckestrel.prom.pid"
    missing = 2_000_000_000
    assert inspect_metrics_pid(pid_path) == ("stopped", None)
    write_metrics_pid(pid_path, os.getpid())
    assert inspect_metrics_pid(pid_path) == ("running", os.getpid())
    write_metrics_pid(pid_path, missing)
    assert inspect_metrics_pid(pid_path) == ("stale", missing)
    pid_path.write_text("not-a-pid\n", encoding="utf-8")
    assert inspect_metrics_pid(pid_path) == ("stale", None)


def test_stop_metrics_daemon_terms_then_clears(tmp_path: Path) -> None:
    pid_path = tmp_path / "tckestrel.prom.pid"
    write_metrics_pid(pid_path, 999)
    signals: list[int] = []
    alive = {"999": True}

    def fake_kill(pid: int, sig: int) -> None:
        signals.append(sig)
        if sig == signal.SIGTERM:
            alive[str(pid)] = False

    stopped = stop_metrics_daemon(
        pid_path,
        kill=fake_kill,
        sleep=lambda _: None,
        alive=lambda pid: alive[str(pid)],
        clock=lambda: 0.0,
        timeout_s=5,
    )
    assert stopped == 999
    assert signals == [signal.SIGTERM]
    assert not pid_path.exists()


def test_stop_metrics_daemon_kills_if_term_ignored(tmp_path: Path) -> None:
    pid_path = tmp_path / "tckestrel.prom.pid"
    write_metrics_pid(pid_path, 999)
    signals: list[int] = []
    ticks = iter([0.0, 5.0])

    stopped = stop_metrics_daemon(
        pid_path,
        kill=lambda pid, sig: signals.append(sig),
        sleep=lambda _: None,
        alive=lambda _pid: True,
        clock=lambda: next(ticks, 5.0),
        timeout_s=5,
    )
    assert stopped == 999
    assert signals == [signal.SIGTERM, signal.SIGKILL]
    assert not pid_path.exists()


def test_stop_metrics_daemon_already_stopped(tmp_path: Path) -> None:
    pid_path = tmp_path / "tckestrel.prom.pid"
    assert stop_metrics_daemon(pid_path) is None
    write_metrics_pid(pid_path, 2_000_000_000)
    assert stop_metrics_daemon(pid_path) is None
    assert not pid_path.exists()


def test_default_metrics_path() -> None:
    assert default_metrics_path("") == (
        Path.home() / "alloy" / "textfile_collector" / "tckestrel.prom"
    )
    assert default_metrics_path("/home/grid/rchauhan/alloy/textfile_collector/") == Path(
        "/home/grid/rchauhan/alloy/textfile_collector/tckestrel.prom"
    )


def test_campaign_active() -> None:
    assert campaign_active([_job()])
    assert campaign_active([_job(status="Held")])
    assert campaign_active([_job(status="Running")])
    assert not campaign_active([])
    assert not campaign_active([_job(status="Completed")])
    assert not campaign_active([_job(status="Removed")])
    assert campaign_active([_job(status="Completed"), _job(status="Idle")])


def test_watch_once_writes_and_returns(tmp_path: Path) -> None:
    dest = tmp_path / "tckestrel.prom"
    sleeps: list[float] = []
    result = run_metrics_watch(
        lambda: [_job()],
        dest,
        "camp",
        once=True,
        sleep=sleeps.append,
    )
    assert result == "once"
    assert sleeps == []
    assert "status=\"Idle\"" in dest.read_text(encoding="utf-8")


def test_watch_exits_when_queue_empties(tmp_path: Path) -> None:
    dest = tmp_path / "tckestrel.prom"
    waves = [[_job()], []]
    sleeps: list[float] = []
    result = run_metrics_watch(
        lambda: waves.pop(0),
        dest,
        "camp",
        interval_s=5,
        sleep=sleeps.append,
    )
    assert result == "done"
    assert sleeps == [5]
    assert waves == []


def test_watch_waits_for_first_submit(tmp_path: Path) -> None:
    dest = tmp_path / "tckestrel.prom"
    waves: list[list] = [[], [_job()], []]
    sleeps: list[float] = []
    result = run_metrics_watch(
        lambda: waves.pop(0),
        dest,
        "camp",
        interval_s=5,
        sleep=sleeps.append,
    )
    assert result == "done"
    assert sleeps == [5, 5]


def test_watch_exits_when_only_completed_remain(tmp_path: Path) -> None:
    dest = tmp_path / "tckestrel.prom"
    result = run_metrics_watch(
        lambda: [_job(status="Completed")],
        dest,
        "camp",
        sleep=lambda _: None,
    )
    assert result == "done"
