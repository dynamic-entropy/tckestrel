from dataclasses import replace
from pathlib import Path

import pytest

from tckestrel.cache import PrefixCache
from tckestrel.config import load_config
from tckestrel.render import (
    RenderError,
    format_duration,
    format_pattern_max_bytes,
    format_si_bit_rate,
    format_size,
    format_target_rate,
    render_cell,
    validate_workload,
    workload_seed,
)
from tckestrel.rucio_backend import MappingBackend

CERN_LFN = "/store/mc/PREMIX/cern-fnal.root"
CERN_PFN = "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"


def test_format_si_bit_rate() -> None:
    assert format_si_bit_rate(0.017) == "17Mbps"
    assert format_si_bit_rate(0.1) == "100Mbps"
    assert format_si_bit_rate(1.0) == "1Gbps"
    assert format_si_bit_rate(1.1) == "1100Mbps"


def test_format_duration() -> None:
    assert format_duration(7200) == "2h"
    assert format_duration(15) == "15s"
    assert format_duration(30) == "30s"
    assert format_duration(120) == "2m"


def test_format_target_rate_uncapped() -> None:
    assert format_target_rate(True, 1.0) == "uncapped"
    assert format_target_rate(False, 1.0) == "1Gbps"


def test_render_uncapped_skips_token_bucket(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    config = replace(
        config, plan=replace(config.plan, uncapped=True, max_bytes_per_session=0)
    )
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
    assert target["target_rate"] == "uncapped"
    assert target["max_inflight"] == 16
    assert target["pattern"]["read_size"] == "8MB"
    assert target["pattern"]["max_bytes"] == "0"


def test_render_uncapped_keeps_session_cap(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    config = replace(
        config, plan=replace(config.plan, uncapped=True, max_bytes_per_session=32_000_000)
    )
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
    assert target["target_rate"] == "uncapped"
    assert target["pattern"]["max_bytes"] == "32MB"


def test_format_pattern_max_bytes_zero_is_eof() -> None:
    assert format_pattern_max_bytes(0) == "0"
    assert format_pattern_max_bytes(32_000_000) == "32MB"


def test_format_size() -> None:
    assert format_size(16000000000) == "16GB"
    assert format_size(16 * 1024**3) == "16GiB"
    assert format_size(32_000_000) == "32MB"
    assert format_size(8_000_000) == "8MB"
    assert format_size(7) == "7"


def test_workload_seed_is_one_based() -> None:
    assert workload_seed(0) == 1
    assert workload_seed(1) == 2
    with pytest.raises(RenderError, match="job index"):
        workload_seed(-1)


def test_render_whole_file_when_max_bytes_is_zero(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    config = replace(config, plan=replace(config.plan, max_bytes_per_session=0))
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
    pattern = result.workload["targets"][0]["pattern"]
    assert pattern["max_bytes"] == "0"
    assert pattern["read_size"] == "8MB"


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
        "sinks",
    }
    assert result.workload["schema_version"] == 1
    assert result.workload["run_id"] == "T2_CH_CERN__T1_US_FNAL"
    assert result.workload["duration"] == "2h"
    assert result.workload["seed"] == 1
    assert result.workload["auth"] == {"mode": "x509"}
    target = result.workload["targets"][0]
    assert target["name"] == "T2_CH_CERN__T1_US_FNAL"
    assert target["endpoint"] == "root://eoscms.cern.ch:1094/"
    assert target["filelist"] == "files.txt"
    assert target["target_rate"] == "17Mbps"
    assert target["pattern"]["read_size"] == "8MB"
    assert target["pattern"]["max_bytes"] == "32MB"
    assert target["pattern"]["max_bytes"] != "auto"
    assert result.workload["sinks"]["job_id"] == "render.0"
    assert "pushgateway" not in result.workload["sinks"]
    assert result.workload["sinks"]["snapshot_interval"] == "30s"
    assert result.workload["sinks"]["chirp"]["prom_path"] == "/home/grid/rchauhan/prom/"
    assert result.workload["sinks"]["chirp"]["classads"] is True
    assert result.job_json.is_file()
    assert result.files_txt.read_text(encoding="utf-8") == (
        "/eos/cms/store/mc/PREMIX/cern-fnal.root\n"
    )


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
    assert first.job_id == second.job_id == "T2_CH_CERN__T1_US_FNAL"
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
    chirp = result.workload["sinks"]["chirp"]
    assert chirp["classads"] is True
    assert chirp["prom_path"] == "/var/lib/node_exporter/textfile_collector/"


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
    assert result.workload["sinks"]["chirp"]["classads"] is True
    assert result.workload["sinks"]["chirp"]["prom_path"] == "/home/grid/rchauhan/prom/"
