import os
from pathlib import Path

import pytest

from helpers import dump_controller, write_link_campaign
from tckestrel.cache import PrefixCache
from tckestrel.config import load_config
from tckestrel.campaign import SidecarRow
from tckestrel.cursor import LfnCursor
from tckestrel.resolve import (
    ResolveError,
    choose_sidecar_rows,
    planned_cell_rate,
    planned_job_rate,
    sidecar_target_bytes,
    resolve_cell,
    resolve_plan,
)
from tckestrel.rucio_backend import (
    MappingBackend,
    ensure_rucio_config,
    packaged_rucio_config,
    pfns_from_replica_records,
    resolve_ca_cert_dir,
)
from tckestrel.site_map import load_default_rse


CERN_LFN = "/store/mc/PREMIX/cern-fnal.root"
CERN_PFN = "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"
FNAL_A = "/store/mc/PREMIX/fnal-kit-a.root"
FNAL_B = "/store/mc/PREMIX/fnal-kit-b.root"


def _cern_map(rse: str, lfns: list[str]) -> dict[str, str]:
    return {lfn: f"root://eoscms.cern.ch:1094//eos/cms{lfn}" for lfn in lfns}


def test_choose_sidecar_rows_fills_job_wall() -> None:
    rows = [
        SidecarRow("/a", 4_000_000_000, "R"),
        SidecarRow("/b", 4_000_000_000, "R"),
        SidecarRow("/c", 4_000_000_000, "R"),
    ]
    assert [r.lfn for r in choose_sidecar_rows(rows, 8_000_000_000)] == ["/a", "/b"]
    unsized = [SidecarRow("/a", None, None), SidecarRow("/b", None, None)]
    assert [r.lfn for r in choose_sidecar_rows(unsized, 16_000_000_000)] == ["/a"]
    with pytest.raises(ResolveError, match="no LFNs"):
        choose_sidecar_rows([], 1)
    assert [r.lfn for r in choose_sidecar_rows(rows, 4_000_000_000, start=1)] == ["/b"]
    assert [r.lfn for r in choose_sidecar_rows(rows, 8_000_000_000, start=1)] == [
        "/b",
        "/c",
    ]
    with pytest.raises(ResolveError, match="exhausted"):
        choose_sidecar_rows(rows, 1, start=3)


def test_planned_cell_rate_includes_overshoot(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,1.0\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"max_job_rate_gbps": 1.0, "overshoot_percent": 10, "job_duration_s": 1800},
    )
    config = load_config(yaml_path)
    assert planned_cell_rate(config, "T2_CH_CERN", "T1_US_FNAL") == pytest.approx(1.1)
    assert planned_job_rate(config, "T2_CH_CERN", "T1_US_FNAL") == pytest.approx(1.1)
    assert sidecar_target_bytes(1.1, 1800) == sidecar_target_bytes(
        planned_job_rate(config, "T2_CH_CERN", "T1_US_FNAL"), 1800
    )


def test_eos_double_slash_normalized(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend(
        {CERN_LFN: "root://eoscms.cern.ch:1094//eos/cms//store/mc/PREMIX/cern-fnal.root"}
    )
    result = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert result.pfns[0].path == "/eos/cms/store/mc/PREMIX/cern-fnal.root"
    assert "//" not in result.pfns[0].path


def test_resolve_fixture_cell(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    result = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert result.rse == "T2_CH_CERN"
    assert result.endpoint == "root://eoscms.cern.ch:1094/"
    assert result.pfns[0].path == "/eos/cms/store/mc/PREMIX/cern-fnal.root"
    assert result.cache_hit is False
    assert backend.calls == 1


def test_resolve_plan_walks_matrix(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "one_link.yaml")
    backend = MappingBackend({CERN_LFN: CERN_PFN})
    results = resolve_plan(
        config,
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert len(results) == 1
    assert results[0].source == "T2_CH_CERN"
    assert results[0].dest == "T1_US_FNAL"


def test_aaa_host_fails(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend(
        {CERN_LFN: "root://cms-xrd-global.cern.ch:1094//store/mc/PREMIX/cern-fnal.root"}
    )
    with pytest.raises(ResolveError, match="AAA"):
        resolve_cell(
            config,
            "T2_CH_CERN",
            "T1_US_FNAL",
            backend=backend,
            cache=PrefixCache(tmp_path / "cache.json"),
        )
    assert not (tmp_path / "cache.json").exists()


def test_cache_hit_skips_api(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    cache_path = tmp_path / "cache.json"
    backend = MappingBackend(_cern_map)
    first = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(cache_path),
    )
    assert backend.calls == 1
    assert first.cache_hit is False

    second = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(cache_path),
    )
    assert backend.calls == 1
    assert second.cache_hit is True
    assert second.pfns[0].path == first.pfns[0].path


def test_cold_slice_calls_api_once(fixtures_dir: Path, tmp_path: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    backend = MappingBackend(
        lambda rse, lfns: {
            lfn: f"root://cmsxrootd.fnal.gov:1094//pnfs/fnal.gov/usr/cms/WAX/11{lfn}"
            for lfn in lfns
        }
    )
    result = resolve_cell(
        config,
        "T1_US_FNAL",
        "T1_DE_KIT",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert backend.calls == 1
    assert [pfn.path for pfn in result.pfns] == [
        f"/pnfs/fnal.gov/usr/cms/WAX/11{FNAL_A}",
        f"/pnfs/fnal.gov/usr/cms/WAX/11{FNAL_B}",
    ]


def test_old_premix_uses_site_map(tmp_path: Path) -> None:
    campaign = tmp_path / "campaign"
    (campaign / "filelists").mkdir(parents=True)
    (campaign / "links.csv").write_text(
        "source,dest,rate_gbps,rse,file_list,n_files,selected_bytes,target_bytes,shortfall\n"
        "T2_CH_CERN,T1_DE_KIT,0.017,,filelists/T2_CH_CERN__T1_DE_KIT.csv,1,100,100,false\n",
        encoding="utf-8",
    )
    (campaign / "filelists" / "T2_CH_CERN__T1_DE_KIT.csv").write_text(
        "file,size\n/store/mc/PREMIX/old.root,100\n",
        encoding="utf-8",
    )
    site_map = tmp_path / "site_map.csv"
    site_map.write_text(
        "cms_site,pnn,disk_rses\nT2_CH_CERN,T2_CH_CERN,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_DE_KIT\nT2_CH_CERN,0.017\n",
        encoding="utf-8",
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="old",
        matrix=matrix,
        filelists_dir=campaign,
        site_map=site_map,
        plan={"read_size_bytes": 1},
    )

    seen: list[str] = []

    def factory(rse: str, lfns: list[str]) -> dict[str, str]:
        seen.append(rse)
        return {lfn: f"root://eoscms.cern.ch:1094//eos/cms{lfn}" for lfn in lfns}

    config = load_config(yaml_path)
    result = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_DE_KIT",
        backend=MappingBackend(factory),
        cache=PrefixCache(tmp_path / "cache.json"),
    )
    assert seen == ["T2_CH_CERN_Disk"]
    assert result.rse == "T2_CH_CERN_Disk"
    assert result.pfns[0].path == "/eos/cms/store/mc/PREMIX/old.root"
    assert load_default_rse(site_map, "T2_CH_CERN") == "T2_CH_CERN_Disk"


def test_packaged_rucio_config(monkeypatch: object, tmp_path: Path) -> None:
    monkeypatch.delenv("RUCIO_CONFIG", raising=False)
    certs = tmp_path / "grid-security" / "certificates"
    certs.mkdir(parents=True)
    monkeypatch.setenv("X509_CERT_DIR", str(certs))
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    path = ensure_rucio_config()
    assert path != packaged_rucio_config()
    text = path.read_text(encoding="utf-8")
    assert "http://cms-rucio.cern.ch" in text
    assert "https://cms-rucio-auth.cern.ch" in text
    assert "auth_type = x509_proxy" in text
    assert f"ca_cert = {certs.as_posix()}" in text
    assert path.as_posix() == os.environ["RUCIO_CONFIG"]
    assert resolve_ca_cert_dir() == certs
    template = packaged_rucio_config().read_text(encoding="utf-8")
    assert "/cvmfs/cms.cern.ch/grid/etc/grid-security/certificates" in template


def test_ca_cert_falls_back_to_etc_grid_security(monkeypatch: object, tmp_path: Path) -> None:
    monkeypatch.delenv("X509_CERT_DIR", raising=False)
    local = tmp_path / "etc" / "grid-security" / "certificates"
    local.mkdir(parents=True)
    monkeypatch.setattr(
        "tckestrel.rucio_backend.CA_CERT_CANDIDATES",
        ("/no/cvmfs/certificates", str(local), str(local.parent)),
    )
    assert resolve_ca_cert_dir() == local


def test_replica_records_fallback() -> None:
    lfn = "/store/mc/PREMIX/x.root"
    mapping = pfns_from_replica_records(
        "T2_CH_CERN",
        [lfn],
        [
            {
                "name": lfn,
                "rses": {"T2_CH_CERN": [CERN_PFN.replace("cern-fnal", "x")]},
            }
        ],
    )
    assert mapping[lfn].startswith("root://eoscms.cern.ch:1094/")


def _link_config(
    tmp_path: Path,
    *,
    n_files: int = 4,
    file_bytes: int = 1_000_000_000,
    rate_gbps: float = 2.0,
    duration_s: int = 8,
    max_job_rate_gbps: float = 1.0,
    min_jobs_per_cell: int = 1,
    shortfall: bool = False,
    overshoot_percent: float = 0,
) -> tuple[object, object]:
    campaign = write_link_campaign(
        tmp_path,
        n_files=n_files,
        file_bytes=file_bytes,
        rate_gbps=rate_gbps,
        shortfall=shortfall,
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        f"source,T1_US_FNAL\nT2_CH_CERN,{rate_gbps}\n", encoding="utf-8"
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        filelists_dir=campaign,
        plan={
            "max_job_rate_gbps": max_job_rate_gbps,
            "min_jobs_per_cell": min_jobs_per_cell,
            "job_duration_s": duration_s,
            "overshoot_percent": overshoot_percent,
            "read_size_bytes": 1,
        },
    )
    return load_config(yaml_path), MappingBackend(
        lambda rse, lfns: {
            lfn: f"root://eoscms.cern.ch:1094//eos/cms{lfn}" for lfn in lfns
        }
    )


def test_cursor_assigns_disjoint_job_slices(tmp_path: Path) -> None:
    config, backend = _link_config(tmp_path)
    cursor = LfnCursor(tmp_path / "lfn_cursor.json")
    first = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        cursor=cursor,
    )
    second = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        cursor=cursor,
    )
    assert [pfn.path for pfn in first.pfns] == ["/eos/cms/store/mc/PREMIX/f0.root"]
    assert [pfn.path for pfn in second.pfns] == ["/eos/cms/store/mc/PREMIX/f1.root"]
    assert first.start_index == 0
    assert first.next_index == second.start_index == 1
    assert second.next_index == 2
    raw = (tmp_path / "lfn_cursor.json").read_text(encoding="utf-8")
    assert '"next_index": 2' in raw


def test_cursor_reload_continues(tmp_path: Path) -> None:
    config, backend = _link_config(tmp_path)
    path = tmp_path / "lfn_cursor.json"
    resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        cursor=LfnCursor(path),
    )
    again = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        cursor=LfnCursor(path),
    )
    assert [pfn.path for pfn in again.pfns] == ["/eos/cms/store/mc/PREMIX/f1.root"]


def test_cursor_exhausted_without_shortfall(tmp_path: Path) -> None:
    config, backend = _link_config(tmp_path, n_files=1)
    cursor = LfnCursor()
    resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        cursor=cursor,
    )
    with pytest.raises(ResolveError, match="exhausted"):
        resolve_cell(
            config,
            "T2_CH_CERN",
            "T1_US_FNAL",
            backend=backend,
            cache=PrefixCache(tmp_path / "cache.json"),
            cursor=cursor,
        )


def test_cursor_recycles_after_ttl_on_shortfall(tmp_path: Path) -> None:
    config, backend = _link_config(tmp_path, n_files=1, shortfall=True)
    cursor = LfnCursor()
    first = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        cursor=cursor,
        now=100.0,
    )
    with pytest.raises(ResolveError, match="exhausted"):
        resolve_cell(
            config,
            "T2_CH_CERN",
            "T1_US_FNAL",
            backend=backend,
            cache=PrefixCache(tmp_path / "cache.json"),
            cursor=cursor,
            now=100.0 + 7199,
        )
    recycled = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        cursor=cursor,
        now=100.0 + 7200,
    )
    assert [pfn.path for pfn in first.pfns] == [pfn.path for pfn in recycled.pfns]


def test_n_jobs_uses_job_rate_not_cell_hold(tmp_path: Path) -> None:
    config, backend = _link_config(
        tmp_path, n_files=4, rate_gbps=2.0, max_job_rate_gbps=1.0
    )
    assert planned_job_rate(config, "T2_CH_CERN", "T1_US_FNAL") == pytest.approx(1.0)
    assert planned_cell_rate(config, "T2_CH_CERN", "T1_US_FNAL") == pytest.approx(2.0)
    cursor = LfnCursor()
    first = resolve_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        cursor=cursor,
    )
    # Cell hold × 8s would be 2 GB (two files). Job hold is 1 Gbps × 8s = 1 file.
    assert len(first.pfns) == 1
