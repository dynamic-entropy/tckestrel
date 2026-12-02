from pathlib import Path

import pytest
import yaml

from helpers import dump_controller
from tckestrel.config import ConfigError, load_config


def test_load_fixture_config(fixtures_dir: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    assert config.campaign_id == "test-6cell"
    assert config.matrix == (fixtures_dir / "matrix.csv").resolve()
    assert config.filelists_dir == (fixtures_dir / "campaign").resolve()
    assert config.plan.max_job_rate_gbps == 0.1
    assert config.plan.min_jobs_per_cell == 1
    assert config.plan.job_duration_s == 7200
    assert config.payload.required_os == "rhel9"
    assert config.submit.requirements.cpus == 1
    assert config.submit.requirements.memory_mb == 1024
    assert config.submit.requirements.disk_mb == 2048
    assert config.submit.condor_pool is None
    assert config.payload.cmssw == "CMSSW_20_1_0_pre2"
    assert config.payload.xrd_loglevel is None
    assert config.submit.keep_claim_idle_s == 600
    assert config.submit.requirements.arch == "X86_64"
    assert config.submit.requirements.opsys == "LINUX"
    assert config.plan.max_bytes_per_session == 32_000_000
    assert config.plan.read_size_bytes == 8_000_000
    assert config.plan.target_rate_sum_gbps is None
    assert config.plan.overshoot_percent == 0.0
    assert config.loop.max_idle_jobs_per_cell == 4
    assert config.loop.rate_deadband_frac == 0.05
    assert config.auth.accounting_group is None
    assert config.auth.proxy is None
    assert config.submit.snapshot_interval_s == 30
    assert config.submit.prom_path == "/home/grid/rchauhan/prom/"
    assert config.submit.backend == "condor"


def test_xrdhover_expands_home(tmp_path: Path, fixtures_dir: Path, monkeypatch: object) -> None:
    home = tmp_path / "home"
    binary = home / "vendor" / "xrdhover"
    binary.parent.mkdir(parents=True)
    binary.write_text("", encoding="utf-8")
    monkeypatch.setenv("HOME", str(home))
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        payload={"binary": "$HOME/vendor/xrdhover"},
    )
    config = load_config(yaml_path)
    assert config.payload.binary == binary


def test_xrdhover_version_strips_v(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        payload={"xrdhover_version": "v0.2.0", "cache_dir": "$HOME/vendor/xrdhover"},
    )
    config = load_config(yaml_path)
    assert config.payload.xrdhover_version == "0.2.0"


def test_load_xrd_loglevel(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        payload={"xrd_loglevel": "Debug"},
    )
    config = load_config(yaml_path)
    assert config.payload.xrd_loglevel == "Debug"


def test_rejects_unknown_xrd_loglevel(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        payload={"xrd_loglevel": "verbose"},
    )
    with pytest.raises(ConfigError, match="payload.xrd_loglevel"):
        load_config(path)


def test_filelists_dir_optional(fixtures_dir: Path) -> None:
    config = load_config(fixtures_dir / "controller_matrix_only.yaml")
    assert config.filelists_dir is None
    assert config.payload.binary is None
    assert config.payload.cache_dir is None
    assert config.payload.xrdhover_version == "latest"


def test_flat_keys_are_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = tmp_path / "controller.yaml"
    yaml_path.write_text(
        yaml.safe_dump(
            {
                "campaign_id": "flat",
                "matrix": str(fixtures_dir / "matrix.csv"),
                "max_job_rate_gbps": 0.2,
                "min_jobs_per_cell": 2,
                "not_a_section": "flat",
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="missing required section: plan"):
        load_config(yaml_path)


def test_loop_section_loads(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        loop={"max_idle_jobs_per_cell": 8, "recycle_lfn_after_s": 1800},
        payload={"xrdhover_version": "v0.3.0", "required_os": "rhel9"},
    )
    config = load_config(yaml_path)
    assert config.loop.max_idle_jobs_per_cell == 8
    assert config.loop.recycle_lfn_after_s == 1800
    assert config.payload.xrdhover_version == "0.3.0"


def test_missing_required_field(tmp_path: Path, fixtures_dir: Path) -> None:
    path = tmp_path / "bad.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "campaign_id": "x",
                "matrix": str(fixtures_dir / "matrix.csv"),
                "plan": {"min_jobs_per_cell": 1},
                "submit": {"prom_path": "/home/grid/rchauhan/prom/"},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="max_job_rate_gbps"):
        load_config(path)


def test_load_accounting_group(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"accounting_group": "group_CMS.analysis"},
    )
    config = load_config(yaml_path)
    assert config.auth.accounting_group == "group_CMS.analysis"
    assert config.auth.proxy is None


def test_load_submit_arch(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"requirements": {"arch": "aarch64"}},
    )
    config = load_config(yaml_path)
    assert config.submit.requirements.arch == "aarch64"


def test_submit_arch_aliases_x86(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"requirements": {"arch": "amd64"}},
    )
    config = load_config(yaml_path)
    assert config.submit.requirements.arch == "X86_64"


def test_rejects_unknown_submit_arch(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"requirements": {"arch": "ppc64le"}},
    )
    with pytest.raises(ConfigError, match="submit.requirements.arch"):
        load_config(path)


def test_load_requirements_slot(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={
            "requirements": {
                "arch": "X86_64",
                "opsys": "Linux",
                "cpus": 2,
                "memory_mb": 1024,
                "disk_mb": 4096,
            }
        },
    )
    config = load_config(yaml_path)
    req = config.submit.requirements
    assert req.arch == "X86_64"
    assert req.opsys == "LINUX"
    assert req.cpus == 2
    assert req.memory_mb == 1024
    assert req.disk_mb == 4096


def test_rejects_unknown_requirements_key(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"requirements": {"gpus": 1}},
    )
    with pytest.raises(ConfigError, match="unknown keys: gpus"):
        load_config(path)


def test_rejects_top_level_requirements(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
    )
    body = yaml.safe_load(path.read_text(encoding="utf-8"))
    body["requirements"] = {"arch": "X86_64"}
    path.write_text(yaml.safe_dump(body), encoding="utf-8")
    with pytest.raises(ConfigError, match="submit.requirements"):
        load_config(path)


def test_rejects_submit_request_cpus(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"request_cpus": 2},
    )
    with pytest.raises(ConfigError, match="submit.requirements.cpus"):
        load_config(path)


def test_load_auth_proxy(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"proxy": {"min_ttl_s": 25200}},
    )
    config = load_config(yaml_path)
    assert config.auth.proxy is not None
    assert config.auth.proxy.min_ttl_s == 25200


def test_rejects_submit_accounting_group(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"accounting_group": "group_CMS.analysis"},
    )
    with pytest.raises(ConfigError, match="auth.accounting_group"):
        load_config(path)


def test_rejects_submit_proxy_min_ttl(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"proxy_min_ttl_s": 25200},
    )
    with pytest.raises(ConfigError, match="auth.proxy.min_ttl_s"):
        load_config(path)


def test_auth_proxy_requires_min_ttl_s(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"proxy": {}},
    )
    with pytest.raises(ConfigError, match="auth.proxy.min_ttl_s"):
        load_config(path)


def test_submit_backend_diracx_is_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"backend": "diracx"},
    )
    with pytest.raises(ConfigError, match="tckestrel.scheduler.JobBackend"):
        load_config(path)


def test_submit_backend_unknown_is_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"backend": "slurm"},
    )
    with pytest.raises(ConfigError, match="not implemented"):
        load_config(path)


def test_rejects_unknown_submit_key(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"universe": "vanilla"},
    )
    with pytest.raises(ConfigError, match="submit unknown keys: universe"):
        load_config(path)


def test_rejects_unknown_auth_key(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"token": "x"},
    )
    with pytest.raises(ConfigError, match="auth unknown keys: token"):
        load_config(path)


def test_rejects_leftover_top_level_key(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
    )
    body = yaml.safe_load(path.read_text(encoding="utf-8"))
    body["max_job_rate_gbps"] = 0.2
    path.write_text(yaml.safe_dump(body), encoding="utf-8")
    with pytest.raises(ConfigError, match="unknown keys: max_job_rate_gbps"):
        load_config(path)


def test_requirements_aliases(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={
            "requirements": {
                "request_cpus": 2,
                "memory": 1024,
                "disk": 4096,
            }
        },
    )
    req = load_config(yaml_path).submit.requirements
    assert req.cpus == 2
    assert req.memory_mb == 1024
    assert req.disk_mb == 4096


def test_rejects_duplicate_requirements_cpus(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"requirements": {"cpus": 1, "request_cpus": 2}},
    )
    with pytest.raises(ConfigError, match="set more than once"):
        load_config(path)


def test_submit_arch_linux_amd64_alias(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"requirements": {"arch": "linux-amd64"}},
    )
    assert load_config(yaml_path).submit.requirements.arch == "X86_64"


def test_rejects_non_positive_rate(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"max_job_rate_gbps": 0},
    )
    with pytest.raises(ConfigError, match="max_job_rate_gbps"):
        load_config(path)


def test_load_overshoot_percent(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"overshoot_percent": 10},
    )
    assert load_config(yaml_path).plan.overshoot_percent == 10
    assert load_config(yaml_path).plan.overshoot_factor == pytest.approx(1.1)


def test_rejects_negative_overshoot_percent(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"overshoot_percent": -1},
    )
    with pytest.raises(ConfigError, match="overshoot_percent"):
        load_config(path)


def test_rejects_read_size_over_8mb(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"read_size_bytes": 16_000_000_000},
    )
    with pytest.raises(ConfigError, match="read_size_bytes"):
        load_config(path)


def test_uncapped_flag(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "uncapped.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"uncapped": True, "min_jobs_per_cell": 250},
    )
    config = load_config(path)
    assert config.plan.uncapped is True
    assert config.plan.max_job_rate_gbps is None
    assert config.plan.min_jobs_per_cell == 250
    assert config.plan.overshoot_percent == 0.0
    assert config.plan.max_bytes_per_session == 0


def test_uncapped_rejects_max_job_rate(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"uncapped": True, "max_job_rate_gbps": 0.5},
    )
    with pytest.raises(ConfigError, match="max_job_rate_gbps"):
        load_config(path)


def test_uncapped_accepts_session_cap(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "uncapped.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={
            "uncapped": True,
            "min_jobs_per_cell": 10,
            "max_bytes_per_session": 32_000_000,
        },
    )
    config = load_config(path)
    assert config.plan.max_bytes_per_session == 32_000_000


def test_uncapped_zero_max_bytes_reads_whole_file(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    path = dump_controller(
        tmp_path / "whole.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"uncapped": True, "min_jobs_per_cell": 10, "max_bytes_per_session": 0},
    )
    config = load_config(path)
    assert config.plan.max_bytes_per_session == 0


def test_rejects_old_max_bytes_per_file_key(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "old.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"max_bytes_per_file": 32_000_000},
    )
    with pytest.raises(ConfigError, match="max_bytes_per_session"):
        load_config(path)


def test_uncapped_rejects_overshoot(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"uncapped": True, "overshoot_percent": 10},
    )
    with pytest.raises(ConfigError, match="overshoot_percent"):
        load_config(path)


def test_rejects_uncapped_not_bool(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"uncapped": "yes"},
    )
    with pytest.raises(ConfigError, match="uncapped"):
        load_config(path)


def test_max_bytes_per_session_zero_reads_whole_open(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    path = dump_controller(
        tmp_path / "whole.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"max_bytes_per_session": 0},
    )
    config = load_config(path)
    assert config.plan.max_bytes_per_session == 0


def test_rejects_max_bytes_per_session_negative(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"max_bytes_per_session": -1},
    )
    with pytest.raises(ConfigError, match="max_bytes_per_session"):
        load_config(path)


def test_prom_path_is_required(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"prom_path": ""},
    )
    with pytest.raises(ConfigError, match="submit.prom_path is required"):
        load_config(yaml_path)


def test_chirp_prom_path_is_unknown(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"chirp_prom_path": "/home/grid/rchauhan/prom/"},
    )
    with pytest.raises(ConfigError, match="chirp_prom_path"):
        load_config(yaml_path)


def test_snapshot_interval_defaults_to_30(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"prom_path": "/var/lib/node_exporter/textfile_collector/"},
    )
    config = load_config(yaml_path)
    assert config.submit.prom_path.endswith("textfile_collector/")
    assert config.submit.snapshot_interval_s == 30


def test_snapshot_interval_explicit_wins(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={
            "prom_path": "/var/lib/node_exporter/textfile_collector/",
            "snapshot_interval_s": 15,
        },
    )
    config = load_config(yaml_path)
    assert config.submit.snapshot_interval_s == 15
