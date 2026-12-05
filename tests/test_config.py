from pathlib import Path

import pytest
import yaml

from helpers import dump_controller
from tckestrel.config import ConfigError, load_config


def test_load_fixture_config(fixtures_dir: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    assert config.campaign_id == "test-6cell"
    assert config.matrix == (fixtures_dir / "matrix.csv").resolve()
    assert config.home == fixtures_dir.resolve()
    assert config.plan.target_rate_gbps == pytest.approx(0.1)
    assert config.plan.uncapped is False
    assert config.plan.wall_s == 8000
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
    assert config.plan.max_session_bytes == 32_000_000
    assert config.plan.read_size_bytes == 8_000_000
    assert config.loop.submits_per_minute == 10
    assert config.loop.ramp_jobs_per_tick == 1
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


def test_relative_binary_does_not_use_the_working_directory(
    tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkout = tmp_path / "checkout"
    (checkout / "bin").mkdir(parents=True)
    (checkout / "bin" / "xrdhover").write_text("decoy", encoding="utf-8")
    monkeypatch.chdir(checkout)
    home = tmp_path / "campaign"
    home.mkdir()
    path = dump_controller(
        home / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        payload={"binary": "bin/xrdhover"},
    )
    config = load_config(path)
    assert config.payload.binary == (home / "bin" / "xrdhover").resolve()
    assert config.payload.binary.is_file() is False


def test_rejects_unknown_xrd_loglevel(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        payload={"xrd_loglevel": "verbose"},
    )
    with pytest.raises(ConfigError, match="payload.xrd_loglevel"):
        load_config(path)


def test_filelists_dir_is_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    text = (fixtures_dir / "controller_matrix_only.yaml").read_text(encoding="utf-8")
    path = tmp_path / "controller.yaml"
    path.write_text(text + "filelists_dir: lists\n", encoding="utf-8")
    (tmp_path / "matrix.csv").write_text(
        (fixtures_dir / "matrix.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="filelists_dir"):
        load_config(path)


def test_desired_dir_is_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    text = (fixtures_dir / "controller_matrix_only.yaml").read_text(encoding="utf-8")
    path = tmp_path / "controller.yaml"
    path.write_text(text + "\nloop:\n  desired_dir: room\n", encoding="utf-8")
    (tmp_path / "matrix.csv").write_text(
        (fixtures_dir / "matrix.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="desired_dir"):
        load_config(path)


def test_omitted_payload_uses_defaults(fixtures_dir: Path) -> None:
    config = load_config(fixtures_dir / "controller_matrix_only.yaml")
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
        loop={"ramp_jobs_per_tick": 8, "submits_per_minute": 30},
        payload={"xrdhover_version": "v0.3.0", "required_os": "rhel9"},
    )
    config = load_config(yaml_path)
    assert config.loop.ramp_jobs_per_tick == 8
    assert config.loop.submits_per_minute == 30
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
    with pytest.raises(ConfigError, match="min_jobs_per_cell is deduced"):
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


def test_submit_backend_diracx_is_an_unknown_backend(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"backend": "diracx"},
    )
    with pytest.raises(ConfigError, match="supported value is condor") as exc:
        load_config(path)
    assert "DIRAC" not in str(exc.value)


def test_submit_backend_unknown_is_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"backend": "slurm"},
    )
    with pytest.raises(ConfigError, match="supported value is condor") as exc:
        load_config(path)
    assert "DIRAC" not in str(exc.value)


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


def test_target_rate_zero_is_uncapped(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "uncapped.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"target_rate_gbps": 0},
    )
    config = load_config(path)
    assert config.plan.target_rate_gbps == 0
    assert config.plan.uncapped is True
    assert config.plan.wall_s == 8000


def test_rejects_negative_target_rate(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"target_rate_gbps": -0.1},
    )
    with pytest.raises(ConfigError, match="target_rate_gbps"):
        load_config(path)


def test_deduced_plan_keys_name_the_replacement(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    path = tmp_path / "old.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "campaign_id": "old",
                "matrix": str(fixtures_dir / "matrix.csv"),
                "plan": {"overshoot_percent": 10},
                "submit": {"prom_path": "/home/grid/rchauhan/prom/"},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="overshoot_percent is deduced"):
        load_config(path)


def test_rejects_read_size_over_8mb(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"read_size_bytes": 16_000_000_000},
    )
    with pytest.raises(ConfigError, match="read_size_bytes"):
        load_config(path)


def test_max_session_defaults_to_512_mb(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"read_size_bytes": 4_000_000},
    )
    config = load_config(path)
    assert config.plan.max_session_bytes == 512_000_000


def test_rejects_old_max_bytes_per_file_key(tmp_path: Path, fixtures_dir: Path) -> None:
    path = tmp_path / "old.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "campaign_id": "old",
                "matrix": str(fixtures_dir / "matrix.csv"),
                "plan": {"max_bytes_per_file": 32_000_000},
                "submit": {"prom_path": "/home/grid/rchauhan/prom/"},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="max_bytes_per_file is deduced"):
        load_config(path)


def test_rejects_zero_max_session_bytes(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"max_session_bytes": 0},
    )
    with pytest.raises(ConfigError, match="max_session_bytes"):
        load_config(path)


def test_proxy_ttl_covers_the_wall(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "short.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"proxy": {"min_ttl_s": 8000}},
    )
    with pytest.raises(ConfigError, match="wall \\+ jitter \\+ 300"):
        load_config(path)
    longer = dump_controller(
        tmp_path / "still-short.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"proxy": {"min_ttl_s": 8300}},
    )
    with pytest.raises(ConfigError, match="10100s"):
        load_config(longer)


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
