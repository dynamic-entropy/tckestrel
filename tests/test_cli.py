import shutil
from pathlib import Path

import pytest

from helpers import dump_controller, set_x509_proxy
from tckestrel.cli import format_jobs, format_workers, main
from tckestrel.backends.condor import RecordingCondor
from tckestrel.scheduler import JobRecord, JobSpec
from tckestrel.payload import Payload
from tckestrel.rucio_backend import MappingBackend

_LINK = "T2_CH_CERN__T1_US_FNAL"


def _copy_campaign(tmp_path: Path, fixtures_dir: Path) -> Path:
    dest = tmp_path / "campaign"
    shutil.copytree(fixtures_dir / "campaign", dest)
    shutil.copytree(fixtures_dir / "prepare", tmp_path / "prepare")
    return dest


def _job_dir(campaign: Path, link: str = _LINK) -> Path:
    return campaign.parent / "run" / "jobs" / link / "0"


def _one_link_yaml(
    tmp_path: Path,
    fixtures_dir: Path,
    campaign: Path,
    *,
    campaign_id: str = "test-onelink",
    auth: dict | None = None,
) -> Path:
    return dump_controller(
        tmp_path / "controller.yaml",
        campaign_id=campaign_id,
        matrix=fixtures_dir / "one_link.csv",
        filelists_dir=campaign,
        plan={"read_size_bytes": 8_000_000, "max_session_bytes": 32_000_000},
        auth=auth,
    )


def test_plan_cli_prints_six_cells(
    fixtures_dir: Path, capsys: object, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TCKESTREL_HOME", str(fixtures_dir))
    code = main(["plan", "--config", str(fixtures_dir / "controller.yaml")])
    captured = capsys.readouterr()
    assert code == 0
    lines = [line for line in captured.out.splitlines() if line.strip()]
    assert lines[0].split()[:5] == ["source", "dest", "rate_gbps", "N", "job_rate_gbps"]
    assert len(lines) == 7
    assert "T2_CH_CERN" in captured.out
    assert "T1_US_FNAL" in captured.out
    assert "MISSING" not in captured.out


def test_plan_cli_missing_links_exits_nonzero(
    tmp_path: Path, fixtures_dir: Path, capsys: object
) -> None:
    campaign = tmp_path / "prepare"
    campaign.mkdir()
    (campaign / "links.csv").write_text(
        "source,dest,rate_gbps,rse,file_list,n_files,selected_bytes,target_bytes,shortfall\n",
        encoding="utf-8",
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="missing",
        matrix=fixtures_dir / "matrix.csv",
        filelists_dir=campaign,
        plan={"read_size_bytes": 1},
    )
    code = main(["plan", "--config", str(yaml_path)])
    captured = capsys.readouterr()
    assert code == 1
    assert "MISSING" in captured.out


def test_plan_cli_rejects_rse_dests(tmp_path: Path, fixtures_dir: Path, capsys: object) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="bad",
        matrix=fixtures_dir / "rse_dest_matrix.csv",
        plan={"read_size_bytes": 1},
    )
    code = main(["plan", "--config", str(yaml_path)])
    captured = capsys.readouterr()
    assert code == 1
    assert "CMS sites" in captured.err


def test_resolve_cli_uses_mock_backend(
    fixtures_dir: Path, tmp_path: Path, capsys: object, monkeypatch: object
) -> None:
    backend = MappingBackend(
        {
            "/store/mc/PREMIX/cern-fnal.root": (
                "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"
            )
        }
    )
    monkeypatch.setattr("tckestrel.resolve.default_backend", lambda: backend)
    monkeypatch.setattr(
        "tckestrel.cli.cache_file", lambda config: tmp_path / "rse_prefix.json"
    )
    shutil.copytree(fixtures_dir / "prepare", tmp_path / "prepare")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "one_link.csv",
    )
    code = main(["resolve", "--config", str(yaml_path)])
    captured = capsys.readouterr()
    assert code == 0
    assert "root://eoscms.cern.ch:1094/" in captured.out
    assert "/eos/cms/store/mc/PREMIX/cern-fnal.root" in captured.out
    assert "cms-xrd-global" not in captured.out


def test_render_cli_writes_job(
    tmp_path: Path, fixtures_dir: Path, capsys: object, monkeypatch: object
) -> None:
    backend = MappingBackend(
        {
            "/store/mc/PREMIX/cern-fnal.root": (
                "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"
            )
        }
    )
    monkeypatch.setattr("tckestrel.cli.default_backend", lambda: backend)
    monkeypatch.setattr(
        "tckestrel.cli.cache_file", lambda config: tmp_path / "rse_prefix.json"
    )
    campaign = _copy_campaign(tmp_path, fixtures_dir)
    yaml_path = _one_link_yaml(tmp_path, fixtures_dir, campaign)
    job_dir = _job_dir(campaign)
    code = main(["render", "--config", str(yaml_path)])
    captured = capsys.readouterr()
    assert code == 0
    assert (job_dir / "job.json").is_file()
    assert (job_dir / "files_0.txt").is_file()
    assert "100Mbps" in (job_dir / "job.json").read_text(encoding="utf-8")
    assert "auto" not in (job_dir / "job.json").read_text(encoding="utf-8")
    assert str(job_dir / "job.json") in captured.out


def test_submit_cli_dry_run_writes_sub(
    tmp_path: Path, fixtures_dir: Path, capsys: object, monkeypatch: object
) -> None:
    backend = MappingBackend(
        {
            "/store/mc/PREMIX/cern-fnal.root": (
                "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"
            )
        }
    )
    binary = tmp_path / "xrdhover"
    binary.write_text("#!/bin/sh\n", encoding="utf-8")
    binary.chmod(0o755)
    set_x509_proxy(tmp_path, monkeypatch)
    monkeypatch.setattr("tckestrel.resolve.default_backend", lambda: backend)
    monkeypatch.setattr(
        "tckestrel.submit.cache_file", lambda config: tmp_path / "rse_prefix.json"
    )
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
            lambda config, arch=None: Payload(
            path=binary, version="0.2.0", arch=arch, fetched=False
        ),
    )
    campaign = _copy_campaign(tmp_path, fixtures_dir)
    yaml_path = _one_link_yaml(tmp_path, fixtures_dir, campaign)
    out = _job_dir(campaign)
    monkeypatch.setattr("tckestrel.run._ensure_file_lists", lambda config: None)
    code = main(
        [
            "run",
            "--config",
            str(yaml_path),
            "--run-once",
            "--dry-run",
        ]
    )
    captured = capsys.readouterr()
    assert code == 0
    assert (out / "job.sub").is_file()
    assert "submitted false" in captured.out
    text = (out / "job.sub").read_text(encoding="utf-8")
    assert "+DESIRED_Sites" in text
    assert '"T1_US_FNAL"' in text
    assert "run job.json" in text
    assert "x509userproxy" in text
    assert "accounting_group" not in text


def test_submit_cli_accounting_group_override(
    tmp_path: Path, fixtures_dir: Path, capsys: object, monkeypatch: object
) -> None:
    backend = MappingBackend(
        {
            "/store/mc/PREMIX/cern-fnal.root": (
                "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"
            )
        }
    )
    binary = tmp_path / "xrdhover"
    binary.write_text("#!/bin/sh\n", encoding="utf-8")
    binary.chmod(0o755)
    set_x509_proxy(tmp_path, monkeypatch)
    monkeypatch.setattr("tckestrel.resolve.default_backend", lambda: backend)
    monkeypatch.setattr(
        "tckestrel.submit.cache_file", lambda config: tmp_path / "rse_prefix.json"
    )
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
            lambda config, arch=None: Payload(
            path=binary, version="0.2.0", arch=arch, fetched=False
        ),
    )
    campaign = _copy_campaign(tmp_path, fixtures_dir)
    yaml_path = _one_link_yaml(
        tmp_path,
        fixtures_dir,
        campaign,
        campaign_id="acct",
        auth={"accounting_group": "group_CMS.yaml"},
    )
    out = _job_dir(campaign)
    monkeypatch.setattr("tckestrel.run._ensure_file_lists", lambda config: None)
    code = main(
        [
            "run",
            "--config",
            str(yaml_path),
            "--run-once",
            "--dry-run",
        ]
    )
    captured = capsys.readouterr()
    assert code == 0, captured.err
    text = (out / "job.sub").read_text(encoding="utf-8")
    assert "accounting_group" in text
    assert "group_CMS.yaml" in text


def test_submit_cli_queues_with_mock(
    tmp_path: Path, fixtures_dir: Path, capsys: object, monkeypatch: object
) -> None:
    backend = MappingBackend(
        {
            "/store/mc/PREMIX/cern-fnal.root": (
                "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"
            )
        }
    )
    binary = tmp_path / "xrdhover"
    binary.write_text("#!/bin/sh\n", encoding="utf-8")
    binary.chmod(0o755)
    recorder = RecordingCondor()
    set_x509_proxy(tmp_path, monkeypatch)
    monkeypatch.setattr("tckestrel.resolve.default_backend", lambda: backend)
    monkeypatch.setattr(
        "tckestrel.submit.cache_file", lambda config: tmp_path / "rse_prefix.json"
    )
    monkeypatch.setattr(
        "tckestrel.run.open_backend", lambda *args, **kwargs: recorder
    )
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
            lambda config, arch=None: Payload(
            path=binary, version="0.2.0", arch=arch, fetched=False
        ),
    )
    campaign = _copy_campaign(tmp_path, fixtures_dir)
    yaml_path = _one_link_yaml(tmp_path, fixtures_dir, campaign)
    monkeypatch.setattr("tckestrel.run._ensure_file_lists", lambda config: None)
    code = main(
        [
            "run",
            "--run-once",
            "--config",
            str(yaml_path),
        ]
    )
    captured = capsys.readouterr()
    assert code == 0
    assert "submitted 100.0" in captured.out
    assert len(recorder.submitted) == 1
    assert recorder.submitted[0].job_id == _LINK


def test_submit_cli_queues_plan(
    tmp_path: Path, fixtures_dir: Path, capsys: object, monkeypatch: object
) -> None:
    backend = MappingBackend(
        {
            "/store/mc/PREMIX/cern-fnal.root": (
                "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"
            ),
            "/store/mc/PREMIX/cern-kit.root": (
                "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-kit.root"
            ),
            "/store/mc/PREMIX/cern-ucsd.root": (
                "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-ucsd.root"
            ),
            "/store/mc/PREMIX/fnal-cern.root": (
                "root://cmsxrootd.fnal.gov:1094//pnfs/fnal.gov/usr/cms/WAX/11"
                "/store/mc/PREMIX/fnal-cern.root"
            ),
            "/store/mc/PREMIX/fnal-kit-a.root": (
                "root://cmsxrootd.fnal.gov:1094//pnfs/fnal.gov/usr/cms/WAX/11"
                "/store/mc/PREMIX/fnal-kit-a.root"
            ),
            "/store/mc/PREMIX/fnal-kit-b.root": (
                "root://cmsxrootd.fnal.gov:1094//pnfs/fnal.gov/usr/cms/WAX/11"
                "/store/mc/PREMIX/fnal-kit-b.root"
            ),
            "/store/mc/PREMIX/fnal-ucsd.root": (
                "root://cmsxrootd.fnal.gov:1094//pnfs/fnal.gov/usr/cms/WAX/11"
                "/store/mc/PREMIX/fnal-ucsd.root"
            ),
        }
    )
    binary = tmp_path / "xrdhover"
    binary.write_text("#!/bin/sh\n", encoding="utf-8")
    binary.chmod(0o755)
    recorder = RecordingCondor()
    set_x509_proxy(tmp_path, monkeypatch)
    monkeypatch.setattr("tckestrel.resolve.default_backend", lambda: backend)
    monkeypatch.setattr(
        "tckestrel.submit.cache_file", lambda config: tmp_path / "rse_prefix.json"
    )
    monkeypatch.setattr(
        "tckestrel.run.open_backend", lambda *args, **kwargs: recorder
    )
    monkeypatch.setattr(
        "tckestrel.submit.ensure_payload",
            lambda config, arch=None: Payload(
            path=binary, version="0.2.0", arch=arch, fetched=False
        ),
    )
    campaign = _copy_campaign(tmp_path, fixtures_dir)
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="test-6cell",
        matrix=fixtures_dir / "matrix.csv",
        filelists_dir=campaign,
        plan={"read_size_bytes": 8_000_000, "max_session_bytes": 32_000_000},
    )
    monkeypatch.setattr("tckestrel.run._ensure_file_lists", lambda config: None)
    code = main(
        [
            "run",
            "--run-once",
            "--config",
            str(yaml_path),
        ]
    )
    captured = capsys.readouterr()
    assert code == 0
    assert "queued 6" in captured.out
    assert len(recorder.submitted) == 6


def test_jobs_and_rm_cli(
    tmp_path: Path, fixtures_dir: Path, capsys: object, monkeypatch: object
) -> None:
    recorder = RecordingCondor()
    recorder.submit(
        JobSpec(
            executable=tmp_path / "xrdhover",
            job_dir=tmp_path,
            dest="T1_US_FNAL",
            campaign_id="test-6cell",
            source="T2_CH_CERN",
            run_id="test-6cell/T2_CH_CERN__T1_US_FNAL",
            job_id="listed.0",
        )
    )
    monkeypatch.setattr(
        "tckestrel.cli.open_backend", lambda *args, **kwargs: recorder
    )
    monkeypatch.setenv("TCKESTREL_HOME", str(fixtures_dir))
    code = main(["jobs", "--config", str(fixtures_dir / "controller.yaml")])
    captured = capsys.readouterr()
    assert code == 0
    assert "100.0" in captured.out
    assert "listed.0" in captured.out
    assert "T1_US_FNAL" in captured.out
    assert "achieved" in captured.out
    assert "target" in captured.out
    assert "ok/fail" in captured.out
    assert "wall_s" in captured.out
    code = main(
        [
            "rm",
            "--config",
            str(fixtures_dir / "controller.yaml"),
        ]
    )
    captured = capsys.readouterr()
    assert code == 0
    assert "removed 1" in captured.out
    assert 'TckestrelCampaign == "test-6cell"' in captured.out
    assert recorder.query("test-6cell") == []


def test_format_jobs_prints_chirp_rates() -> None:
    text = format_jobs(
        [
            JobRecord(
                id="1391501.0",
                status="Running",
                dest="T2_ES_CIEMAT",
                source="T2_CH_CERN",
                campaign_id="rate-hold-n1",
                run_id="T2_CH_CERN__T2_ES_CIEMAT",
                job_id="T2_CH_CERN__T2_ES_CIEMAT",
                chirp_achieved_rate=2.48e7,
                chirp_target_rate=2.5e7,
                chirp_bytes_total=3_200_000_000,
                chirp_sessions_ok=40,
                chirp_sessions_fail=0,
                chirp_wall_s=180.5,
            )
        ]
    )
    header = text.splitlines()[0]
    assert header.split() == [
        "cluster",
        "status",
        "source",
        "dest",
        "job_id",
        "achieved",
        "target",
        "bytes",
        "ok/fail",
        "wall_s",
    ]
    assert "2.48e+07" in text
    assert "2.5e+07" in text
    assert "3200000000" in text
    assert "40/0" in text
    assert "180.5" in text


def test_format_jobs_dashes_missing_chirp() -> None:
    text = format_jobs(
        [
            JobRecord(
                id="100.0",
                status="Idle",
                dest="T2_ES_CIEMAT",
                source="T2_CH_CERN",
                campaign_id="rate-hold-n1",
                run_id="T2_CH_CERN__T2_ES_CIEMAT",
                job_id="T2_CH_CERN__T2_ES_CIEMAT",
            )
        ]
    )
    row = text.splitlines()[1]
    assert "Idle" in row
    assert row.count("-") >= 4


def test_format_workers_counts_hosts_per_dest() -> None:
    text = format_workers(
        [
            JobRecord(
                id="1.0",
                status="Running",
                dest="T2_ES_CIEMAT",
                source="T2_CH_CERN",
                campaign_id="camp",
                run_id="r",
                job_id="a",
                remote_host="slot1@wn-a.example",
            ),
            JobRecord(
                id="2.0",
                status="Running",
                dest="T2_ES_CIEMAT",
                source="T2_CH_CERN",
                campaign_id="camp",
                run_id="r",
                job_id="b",
                remote_host="slot2@wn-a.example",
            ),
            JobRecord(
                id="3.0",
                status="Running",
                dest="T2_ES_CIEMAT",
                source="T2_CH_CERN",
                campaign_id="camp",
                run_id="r",
                job_id="c",
                remote_host="slot1@wn-b.example",
            ),
            JobRecord(
                id="4.0",
                status="Idle",
                dest="T2_ES_CIEMAT",
                source="T2_CH_CERN",
                campaign_id="camp",
                run_id="r",
                job_id="d",
            ),
        ]
    )
    assert "T2_ES_CIEMAT  2  3" in text
    assert "wn-a.example  2" in text
    assert "wn-b.example  1" in text
    assert format_workers([]) == "workers  nodes 0"


def test_payload_cli_uses_cache(
    tmp_path: Path, fixtures_dir: Path, capsys: object
) -> None:
    dest_dir = tmp_path / "vendor"
    binary = dest_dir / "0.2.0" / "linux-amd64" / "xrdhover"
    binary.parent.mkdir(parents=True)
    binary.write_bytes(b"#!/bin/sh\n")
    binary.chmod(0o755)
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="payload",
        matrix=fixtures_dir / "matrix.csv",
        plan={"read_size_bytes": 1},
        payload={"cache_dir": str(dest_dir), "xrdhover_version": "0.2.0"},
    )
    code = main(["payload", "--config", str(yaml_path)])
    captured = capsys.readouterr()
    assert code == 0
    assert "linux-amd64" in captured.out
    assert str(binary) in captured.out
    assert "fetched   false" in captured.out


def test_resolve_cli_needs_database_credentials(
    fixtures_dir: Path, tmp_path: Path, capsys: object, monkeypatch: object
) -> None:
    for name in (
        "TCKESTREL_RUCIO_DB_USER",
        "TCKESTREL_RUCIO_DB_PASSWORD",
        "TCKESTREL_RUCIO_DB_DSN",
        "RUCIO_CONFIG",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(
        "tckestrel.cli.cache_file", lambda config: tmp_path / "rse_prefix.json"
    )
    shutil.copytree(fixtures_dir / "prepare", tmp_path / "prepare")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "one_link.csv",
    )
    code = main(["resolve", "--config", str(yaml_path)])
    captured = capsys.readouterr()
    assert code == 1
    assert "Traceback" not in captured.err
    assert "database credentials" in captured.err


def test_run_parser_rejects_dry_run_without_run_once(capsys: object) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["run", "-c", "controller.yaml", "--dry-run"])
    assert exc.value.code == 2


def test_removed_commands_are_rejected() -> None:
    for argv in (
        ["submit", "-c", "controller.yaml"],
        ["loop", "-c", "controller.yaml"],
        ["run", "-c", "controller.yaml", "--background"],
        ["run", "-c", "controller.yaml", "--pool", "vocms4100.cern.ch"],
        ["jobs", "-c", "controller.yaml", "--schedd", "crab3@vocms059.cern.ch"],
        ["render", "-c", "controller.yaml", "--out", "/tmp/out"],
        ["payload", "-c", "controller.yaml", "--arch", "X86_64"],
    ):
        with pytest.raises(SystemExit) as exc:
            main(argv)
        assert exc.value.code == 2


def test_cli_rejects_cell_flag(fixtures_dir: Path) -> None:
    with pytest.raises(SystemExit) as exc:
        main(
            [
                "run",
                "--config",
                str(fixtures_dir / "one_link.yaml"),
                "--cell",
                "T2_CH_CERN,T1_US_FNAL",
            ]
        )
    assert exc.value.code == 2


def test_bad_log_level_env_exits_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("TCKESTREL_LOG_LEVEL", "verbose")
    code = main(["plan", "--config", "missing.yaml"])
    captured = capsys.readouterr()
    assert code == 2
    assert captured.err.strip() == (
        "tckestrel: TCKESTREL_LOG_LEVEL must be DEBUG, INFO, WARNING, or ERROR"
    )
    assert captured.out == ""


def test_log_level_after_the_command(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fixtures_dir: Path,
) -> None:
    monkeypatch.setenv("TCKESTREL_HOME", str(fixtures_dir))
    monkeypatch.setenv("TCKESTREL_LOG_LEVEL", "ERROR")
    code = main(
        [
            "plan",
            "--config",
            str(fixtures_dir / "controller.yaml"),
            "--log-level",
            "INFO",
        ]
    )
    assert code == 0
    import logging

    logging.getLogger("tckestrel.plan").info("visible")
    err = capsys.readouterr().err
    assert "INFO tckestrel.plan: visible" in err


def test_unknown_log_level_flag_exits_2() -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--log-level", "verbose", "plan", "-c", "controller.yaml"])
    assert exc.value.code == 2


def test_log_level_flag_overrides_env(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fixtures_dir: Path,
) -> None:
    monkeypatch.setenv("TCKESTREL_HOME", str(fixtures_dir))
    monkeypatch.setenv("TCKESTREL_LOG_LEVEL", "ERROR")
    code = main(
        [
            "--log-level",
            "INFO",
            "plan",
            "--config",
            str(fixtures_dir / "controller.yaml"),
        ]
    )
    assert code == 0
    import logging

    logging.getLogger("tckestrel.plan").info("visible")
    err = capsys.readouterr().err
    assert "INFO tckestrel.plan: visible" in err


def test_plan_missing_sidecar_logs_without_prefix(
    tmp_path: Path, fixtures_dir: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    campaign = tmp_path / "prepare"
    campaign.mkdir()
    (campaign / "links.csv").write_text(
        "source,dest,rate_gbps,rse,file_list,n_files,selected_bytes,target_bytes,shortfall\n",
        encoding="utf-8",
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="missing",
        matrix=fixtures_dir / "matrix.csv",
        filelists_dir=campaign,
        plan={"read_size_bytes": 1},
    )
    code = main(["plan", "--config", str(yaml_path)])
    captured = capsys.readouterr()
    assert code == 1
    assert "MISSING" in captured.out
    assert "ERROR tckestrel.plan: one or more cells have no links.csv row or sidecar" in captured.err
    assert "tckestrel plan:" not in captured.err
