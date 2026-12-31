from dataclasses import replace
from pathlib import Path

import pytest

from tckestrel.cache import PrefixCache
from tckestrel.config import load_config
from tckestrel.pfn import parse_root_pfn
from tckestrel.render import (
    RenderError,
    format_duration,
    format_si_bit_rate,
    format_size,
    format_target_rate,
    timeout_s_at_min_rate,
    render_cell,
    validate_workload,
    workload_seed,
    write_index_filelists,
)
from tckestrel.rucio_backend import MappingBackend

CERN_LFN = "/store/mc/PREMIX/cern-fnal.root"
CERN_PFN = "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"


def test_format_si_bit_rate() -> None:
    assert format_si_bit_rate(0.017) == "17Mbps"
    assert format_si_bit_rate(0.1) == "100Mbps"
    assert format_si_bit_rate(1.0) == "1Gbps"
    assert format_si_bit_rate(1.1) == "1100Mbps"


def test_timeout_s_at_min_rate_is_one_mbps() -> None:
    assert timeout_s_at_min_rate(512_000_000) == 4096
    assert timeout_s_at_min_rate(16_777_216) == 135
    assert timeout_s_at_min_rate(32_000_000) == 256
    assert timeout_s_at_min_rate(8_000_000) == 64


def test_format_duration() -> None:
    assert format_duration(7200) == "2h"
    assert format_duration(15) == "15s"
    assert format_duration(30) == "30s"
    assert format_duration(120) == "2m"


def test_format_target_rate_zero_skips_the_bucket() -> None:
    assert format_target_rate(0) == "0"
    assert format_target_rate(1.0) == "1Gbps"


def test_render_uncapped_skips_token_bucket(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    config = replace(config, plan=replace(config.plan, target_rate_gbps=0.0))
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    result = render_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="render.0",
        out_dir=tmp_path / "job",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    target = result.workload["targets"][0]
    assert target["target_rate"] == "0"
    assert target["read_pattern"]["read_size"] == "8MB"
    assert target["read_pattern"]["max_session_bytes"] == "32MB"
    assert target["read_pattern"]["max_inflight"] == 16


def test_format_size() -> None:
    assert format_size(16000000000) == "16GB"
    assert format_size(16 * 1024**3) == "16GiB"
    assert format_size(32_000_000) == "32MB"
    assert format_size(8_000_000) == "8MB"
    assert format_size(7) == "7"


def test_write_index_filelists_can_write_one_slice(tmp_path: Path) -> None:
    written = write_index_filelists(
        tmp_path,
        [parse_root_pfn(f"root://h.example:1094//store/{name}") for name in "abc"],
        ((0,), (1,), (2,)),
        only_index=1,
    )
    assert [path.name for path in written] == ["files_1.txt"]
    assert (tmp_path / "files_1.txt").read_text(encoding="utf-8") == "/store/b\n"
    assert not (tmp_path / "files_0.txt").exists()
    assert not (tmp_path / "files_2.txt").exists()


def test_workload_seed_is_one_based() -> None:
    assert workload_seed(0) == 1
    assert workload_seed(1) == 2
    with pytest.raises(RenderError, match="job index"):
        workload_seed(-1)


def test_job_duration_spreads_indexes_across_thirty_minutes() -> None:
    from tckestrel.config import DURATION_JITTER_S, job_duration_s

    assert DURATION_JITTER_S == 1800
    assert job_duration_s(8000, 0, 1) == 8000
    assert job_duration_s(8000, 0, 5) == 8000
    assert job_duration_s(8000, 4, 5) == 9800
    assert job_duration_s(8000, 1, 5) == 8450
    assert job_duration_s(8000, 2, 5) == 8900
    with pytest.raises(ValueError):
        job_duration_s(8000, 5, 5)


def test_render_fixture_cell_shape(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    result = render_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="render.0",
        out_dir=tmp_path / "job",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert set(result.workload) == {
        "schema_version",
        "run_id",
        "duration",
        "seed",
        "auth",
        "targets",
        "client_tuning",
        "metrics",
    }
    assert result.workload["schema_version"] == 1
    assert result.workload["run_id"] == "T2_CH_CERN__T1_US_FNAL"
    assert result.workload["duration"] == "8000s"
    assert result.workload["seed"] == 1
    assert result.workload["auth"] == {"mode": "x509"}
    target = result.workload["targets"][0]
    assert target["name"] == "T2_CH_CERN__T1_US_FNAL"
    assert target["endpoint"] == "root://eoscms.cern.ch:1094/"
    assert target["filelist"] == "files.txt"
    assert target["target_rate"] == "100Mbps"
    assert target["read_pattern"]["read_size"] == "8MB"
    assert target["read_pattern"]["max_session_bytes"] == "32MB"
    assert target["read_pattern"]["max_inflight"] == 16
    tuning = result.workload["client_tuning"]
    assert tuning["session_timeout"] == "256s"
    assert tuning["request_timeout"] == 64
    assert result.workload["metrics"]["job_id"] == "render.0"
    assert result.workload["metrics"]["interval"] == "30s"
    assert result.workload["metrics"]["prom_path"] == "/home/grid/rchauhan/prom/"
    assert result.job_json.is_file()
    assert result.files_txt.read_text(encoding="utf-8") == (
        "/eos/cms/store/mc/PREMIX/cern-fnal.root\n"
    )
    assert "scitag" not in result.workload


def test_render_copies_scitag_into_job_json(fixtures_dir: Path, tmp_path: Path) -> None:
    config = replace(load_config(fixtures_dir / "controller.yaml"), scitag=196)
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    result = render_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="render.0",
        out_dir=tmp_path / "job",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert result.workload["scitag"] == 196


def test_render_link_ids(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    first = render_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        out_dir=tmp_path / "a",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    second = render_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        out_dir=tmp_path / "b",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert first.job_id == second.job_id == "T2_CH_CERN__T1_US_FNAL__test-6cell__0"
    assert first.run_id == second.run_id == "T2_CH_CERN__T1_US_FNAL"


def test_render_validate_stub(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    binary = tmp_path / "xrdhover"
    binary.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    binary.chmod(0o755)
    result = render_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="ok.0",
        out_dir=tmp_path / "job",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        validate=validate_workload,
        xrdhover=binary,
    )
    assert result.job_json.is_file()


def test_render_validate_nonzero(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    binary = tmp_path / "xrdhover"
    binary.write_text("#!/bin/sh\necho bad rate >&2\nexit 2\n", encoding="utf-8")
    binary.chmod(0o755)
    with pytest.raises(RenderError, match="validate failed"):
        render_cell(
            config,
            "T2_CH_CERN",
            "T1_US_FNAL",
            out_dir=tmp_path / "job",
            backend=backend,
            cache=PrefixCache(tmp_path / "cache.json"),
            validate=validate_workload,
            xrdhover=binary,
        )


def test_render_includes_chirp_when_prom_path_set(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    config = replace(
        config,
        submit=replace(
            config.submit,
            prom_path="/var/lib/node_exporter/textfile_collector/",
        ),
    )
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    result = render_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="chirp.0",
        out_dir=tmp_path / "job",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert result.workload["metrics"]["prom_path"] == (
        "/var/lib/node_exporter/textfile_collector/"
    )


def test_render_always_includes_chirp(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    result = render_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="chirp.1",
        out_dir=tmp_path / "job",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert result.workload["metrics"]["prom_path"] == "/home/grid/rchauhan/prom/"
