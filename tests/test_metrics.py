from pathlib import Path

from tckestrel.condor import CondorJob
from tckestrel.metrics import (
    MIB,
    default_metrics_path,
    encode_metrics,
    write_metrics_file,
)


def _job(**kwargs: object) -> CondorJob:
    fields = {
        "cluster": 100,
        "proc": 0,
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
    return CondorJob(**fields)  # type: ignore[arg-type]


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


def test_encode_running_mismatch_and_max_usage() -> None:
    jobs = [
        _job(
            cluster=1,
            status="Running",
            glidein_site="T2_ES_CIEMAT",
            memory_usage_mb=200,
            cpus_usage=0.2,
            disk_usage_kb=1000,
        ),
        _job(
            cluster=2,
            status="Running",
            dest="T2_IT_Rome",
            run_id="T2_CH_CERN__T2_IT_Rome",
            job_id="b",
            glidein_site="T1_IT_CNAF",
            memory_usage_mb=412,
            cpus_usage=0.9,
            disk_usage_kb=5000,
        ),
        _job(cluster=3, status="Idle", memory_usage_mb=999, cpus_usage=9, disk_usage_kb=9e9),
    ]
    text = encode_metrics(jobs, "camp")
    assert 'status="Running"} 1' in text
    assert (
        'tckestrel_job_dest_mismatch{campaign_id="camp",dest="T2_IT_Rome",'
        'glidein_site="T1_IT_CNAF"} 1'
    ) in text
    assert "T2_ES_CIEMAT" in text and 'glidein_site="T2_ES_CIEMAT"' not in text
    assert f'tckestrel_memory_usage_bytes{{campaign_id="camp"}} {412 * MIB:.0f}' in text
    assert 'tckestrel_cpus_usage{campaign_id="camp"} 0.9' in text
    assert f'tckestrel_disk_usage_bytes{{campaign_id="camp"}} {5000 * 1024:.0f}' in text


def test_encode_holds_by_reason() -> None:
    text = encode_metrics(
        [
            _job(status="Held", hold_reason="Error from slot1: job used too much memory"),
            _job(cluster=2, status="Held", hold_reason="Error from slot1: job used too much memory"),
            _job(cluster=3, status="Held"),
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


def test_default_metrics_path() -> None:
    assert default_metrics_path("") is None
    assert default_metrics_path("/home/grid/rchauhan/alloy/textfile_collector/") == Path(
        "/home/grid/rchauhan/alloy/textfile_collector/tckestrel.prom"
    )
