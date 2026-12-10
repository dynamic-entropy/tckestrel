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
    assert config.auth.accounting_group is None
    assert config.auth.proxy is None
    assert config.submit.snapshot_interval_s == 30
    assert config.submit.prom_path == "/home/grid/rchauhan/prom/"
    assert config.submit.backend == "condor"


def test_payload_location_keys_are_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    for key in ("binary", "cache_dir"):
        path = dump_controller(
            tmp_path / "controller.yaml",
            matrix=fixtures_dir / "matrix.csv",
            payload={key: "/tmp/xrdhover"},
        )
        with pytest.raises(ConfigError, match=key):
            load_config(path)


def test_xrdhover_version_strips_v(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        payload={"xrdhover_version": "v0.6.1"},
    )
    config = load_config(yaml_path)
    assert config.payload.xrdhover_version == "0.6.1"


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


def test_unknown_key_is_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
    )
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw["not_a_key"] = 1
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    with pytest.raises(ConfigError, match="unknown keys: not_a_key"):
        load_config(path)


def test_unknown_nested_key_is_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
    )
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw["plan"]["not_a_key"] = 1
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    with pytest.raises(ConfigError, match="plan unknown keys: not_a_key"):
        load_config(path)


def test_omitted_payload_uses_defaults(fixtures_dir: Path) -> None:
    config = load_config(fixtures_dir / "controller_matrix_only.yaml")
    assert config.payload.xrdhover_version == "latest"


def test_flat_keys_are_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = tmp_path / "controller.yaml"
    yaml_path.write_text(
        yaml.safe_dump(
            {
                "campaign_id": "flat",
                "matrix": str(fixtures_dir / "matrix.csv"),
                "not_a_section": "flat",
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="missing required section: plan"):
        load_config(yaml_path)


def test_load_accounting_group(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"accounting_group": "group_CMS.analysis"},
    )
    config = load_config(yaml_path)
    assert config.auth.accounting_group == "group_CMS.analysis"
    assert config.auth.accounting_group_user is None
    assert config.auth.proxy is None


def test_load_bare_accounting_group_requires_user(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"accounting_group": "highprio"},
    )
    with pytest.raises(ConfigError, match="accounting_group_user is required"):
        load_config(yaml_path)


def test_load_accounting_group_user(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={
            "accounting_group": "highprio",
            "accounting_group_user": "rchauhan",
        },
    )
    config = load_config(yaml_path)
    assert config.auth.accounting_group == "highprio"
    assert config.auth.accounting_group_user == "rchauhan"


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


def test_unknown_requirements_key_is_rejected(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"requirements": {"not_a_key": 1}},
    )
    with pytest.raises(ConfigError, match="unknown keys: not_a_key"):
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


def test_auth_proxy_requires_min_ttl_s(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        auth={"proxy": {}},
    )
    with pytest.raises(ConfigError, match="auth.proxy.min_ttl_s"):
        load_config(path)


def test_spool_defaults_off(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"condor_schedd": "crab3@vocms059.cern.ch"},
    )
    assert load_config(path).submit.spool is False


def test_spool_copies_a_remote_initialdir(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"condor_schedd": "crab3@vocms059.cern.ch", "spool": True},
    )
    assert load_config(path).submit.spool is True


def test_spool_requires_a_schedd(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"spool": True},
    )
    with pytest.raises(ConfigError, match="submit.spool requires submit.condor_schedd"):
        load_config(path)


def test_spool_must_be_a_bool(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"condor_schedd": "crab3@vocms059.cern.ch", "spool": "yes"},
    )
    with pytest.raises(ConfigError, match="submit.spool must be true or false"):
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


def test_submit_arch_linux_amd64_alias(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        submit={"requirements": {"arch": "linux-amd64"}},
    )
    assert load_config(yaml_path).submit.requirements.arch == "X86_64"


def _plan_yaml(path: Path, plan: dict) -> Path:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw["plan"] = plan
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    return path


def test_duration_s_is_required(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(tmp_path / "controller.yaml", matrix=fixtures_dir / "matrix.csv")
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw["plan"].pop("duration_s", None)
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    with pytest.raises(ConfigError, match="missing required field: plan.duration_s"):
        load_config(path)


@pytest.mark.parametrize("value", [0, -1, 1.5, True, "8000s"])
def test_duration_s_rejects_bad_values(
    tmp_path: Path, fixtures_dir: Path, value: object
) -> None:
    path = _plan_yaml(
        dump_controller(tmp_path / "controller.yaml", matrix=fixtures_dir / "matrix.csv"),
        {"duration_s": value},
    )
    with pytest.raises(ConfigError, match="plan.duration_s"):
        load_config(path)


def test_wall_s_is_the_configured_duration(tmp_path: Path, fixtures_dir: Path) -> None:
    path = _plan_yaml(
        dump_controller(tmp_path / "controller.yaml", matrix=fixtures_dir / "matrix.csv"),
        {"duration_s": 3600, "target_rate_gbps": 0.4, "rate_sets": {"rest": [0.1, 2]}},
    )
    config = load_config(path)
    assert config.plan.duration_s == 3600
    assert config.plan.wall_s == 3600


def test_proxy_floor_follows_duration_s(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "short.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"duration_s": 1000},
        auth={"proxy": {"min_ttl_s": 3099}},
    )
    with pytest.raises(ConfigError, match=r"duration_s \+ 1800 \+ 300 \(3100s\)"):
        load_config(path)
    ok = dump_controller(
        tmp_path / "ok.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"duration_s": 1000},
        auth={"proxy": {"min_ttl_s": 3100}},
    )
    assert load_config(ok).auth.proxy is not None
    assert load_config(ok).auth.proxy.min_ttl_s == 3100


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
    with pytest.raises(ConfigError, match=r"duration_s \+ 1800 \+ 300"):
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


def _with_scitag(path: Path, value: object) -> Path:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw["scitag"] = value
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    return path


def test_scitag_defaults_to_unset(fixtures_dir: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    assert config.scitag is None


def test_scitag_loads_cms_data_challenge(tmp_path: Path, fixtures_dir: Path) -> None:
    path = _with_scitag(
        dump_controller(tmp_path / "controller.yaml", matrix=fixtures_dir / "matrix.csv"),
        196,
    )
    config = load_config(path)
    assert config.scitag == 196


@pytest.mark.parametrize("value", [0, 64, 65536, -1, True, "cms"])
def test_scitag_rejects_values_outside_the_flow_range(
    tmp_path: Path, fixtures_dir: Path, value: object
) -> None:
    path = _with_scitag(
        dump_controller(tmp_path / "controller.yaml", matrix=fixtures_dir / "matrix.csv"),
        value,
    )
    with pytest.raises(ConfigError, match=r"scitag must be an integer in \[65, 65535\]"):
        load_config(path)


def test_rate_sets_select_the_smallest_bound_above_the_cell(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={
            "rate_sets": {
                100: [1, 0.4, 0.2, 0.1],
                10: [0.4, 0.1],
                "rest": 2,
            }
        },
    )
    sets = load_config(path).plan.rate_sets
    assert sets is not None
    assert sets.for_rate(9.2) == (0.4, 0.1)
    assert sets.for_rate(10) == (1, 0.4, 0.2, 0.1)
    assert sets.for_rate(100) == (2,)
    assert load_config(path).plan.wall_s == 8000


def test_rate_sets_require_rest_and_reject_uncapped(
    tmp_path: Path, fixtures_dir: Path
) -> None:
    missing = dump_controller(
        tmp_path / "missing.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"rate_sets": {10: [0.4, 0.1]}},
    )
    with pytest.raises(ConfigError, match="missing rest"):
        load_config(missing)
    uncapped = dump_controller(
        tmp_path / "uncapped.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"target_rate_gbps": 0, "rate_sets": {"rest": 2}},
    )
    with pytest.raises(ConfigError, match="cannot be set when"):
        load_config(uncapped)


def test_rate_sets_reject_nan(tmp_path: Path, fixtures_dir: Path) -> None:
    path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        plan={"rate_sets": {"rest": 2}},
    )
    path.write_text(path.read_text(encoding="utf-8").replace("rest: 2", "rest: .nan"), encoding="utf-8")
    with pytest.raises(ConfigError, match="must be > 0"):
        load_config(path)
