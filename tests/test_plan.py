from pathlib import Path

import pytest

from helpers import dump_controller, write_link_campaign
from tckestrel.config import load_config
from tckestrel.plan import PlanError, build_plan, has_missing, jobs_for_rate, slice_indexes
from tckestrel.config import SLICE_BYTES


def test_jobs_for_rate_requires_an_integer_multiple() -> None:
    assert jobs_for_rate(100.0, 0.1) == 1000
    assert jobs_for_rate(0.1, 0.1) == 1
    with pytest.raises(PlanError, match="integer multiple"):
        jobs_for_rate(0.017, 0.1)


def test_slice_indexes_keeps_full_groups_only() -> None:
    groups = slice_indexes([60_000_000_000, 40_000_000_000, 10])
    assert groups == [[0, 1]]
    assert slice_indexes([SLICE_BYTES + 1]) == [[0]]
    assert slice_indexes([SLICE_BYTES - 1]) == []


def test_join_fixture_campaign(fixtures_dir: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    rows = build_plan(config)
    assert len(rows) == 6
    assert not has_missing(rows)
    by_pair = {(r.source, r.dest): r for r in rows}

    cern_kit = by_pair[("T2_CH_CERN", "T1_DE_KIT")]
    assert cern_kit.n_jobs == 1
    assert cern_kit.job_rate_gbps == pytest.approx(0.1)
    assert cern_kit.rse == "T2_CH_CERN"
    assert cern_kit.n_files == 1
    assert cern_kit.shortfall is False
    assert cern_kit.file_slices == ((0,),)

    fnal_kit = by_pair[("T1_US_FNAL", "T1_DE_KIT")]
    assert fnal_kit.rse == "T1_US_FNAL_Disk"
    assert fnal_kit.n_files == 2
    assert fnal_kit.file_slices == ((0, 1),)


def test_matrix_only_leaves_file_fields_blank(fixtures_dir: Path, tmp_path: Path) -> None:
    (tmp_path / "matrix.csv").write_text(
        (fixtures_dir / "matrix.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (tmp_path / "controller.yaml").write_text(
        (fixtures_dir / "controller_matrix_only.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    config = load_config(tmp_path / "controller.yaml")
    rows = build_plan(config)
    assert len(rows) == 6
    assert not has_missing(rows)
    assert all(r.rse is None and r.n_files is None and r.file_slices == () for r in rows)
    assert all(r.n_jobs == 1 and r.job_rate_gbps == pytest.approx(0.1) for r in rows)


def test_missing_links_row(tmp_path: Path, fixtures_dir: Path) -> None:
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
        plan={"read_size_bytes": 1},
    )
    rows = build_plan(load_config(yaml_path))
    assert len(rows) == 6
    assert has_missing(rows)
    assert all(r.missing and r.n_jobs == 1 for r in rows)


def test_paced_rate_is_the_per_job_hold(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,1.0\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="paced",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1},
    )
    cell = build_plan(load_config(yaml_path))[0]
    assert cell.n_jobs == 10
    assert cell.job_rate_gbps == pytest.approx(0.1)
    assert cell.hold_rate_gbps == pytest.approx(1.0)


def test_short_sidecar_cannot_fill_x(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    campaign = write_link_campaign(tmp_path, n_files=1, rate_gbps=0.2)
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="short",
        matrix=matrix,
    )
    with pytest.raises(PlanError, match="prepared 1 job lists"):
        build_plan(load_config(yaml_path))


def test_uncapped_x_is_the_slice_count(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,100\n", encoding="utf-8")
    campaign = write_link_campaign(tmp_path, n_files=3, rate_gbps=100)
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="uncapped",
        matrix=matrix,
        plan={"target_rate_gbps": 0},
    )
    cell = build_plan(load_config(yaml_path))[0]
    assert cell.n_jobs == 3
    assert cell.job_rate_gbps == 0.0
    assert cell.hold_rate_gbps == 0.0
    assert len(cell.file_slices) == 3


def test_rate_sets_fill_the_leftover_with_the_smallest_rate(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_DE_KIT,T1_IT_CNAF,T1_US_FNAL\n"
        "T2_CH_CERN,9.2,10.8,100\n",
        encoding="utf-8",
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="bands",
        matrix=matrix,
        plan={
            "target_rate_gbps": 0.1,
            "rate_sets": {
                10: [0.4, 0.1],
                100: [1, 0.4, 0.2, 0.1],
                "rest": 2,
            },
        },
    )
    rows = {row.dest: row for row in build_plan(load_config(yaml_path))}
    kit = rows["T1_DE_KIT"]
    assert kit.n_jobs == 38
    assert kit.job_rates == (0.4,) * 18 + (0.1,) * 20
    assert kit.hold_rate_gbps == pytest.approx(9.2)
    assert kit.rate_label() == "18x0.4+20x0.1"
    assert kit.duration_s(0) == 2000
    assert kit.duration_s(17) == 3800
    assert kit.duration_s(18) == 8000
    assert kit.duration_s(37) == 9800
    cnaf = rows["T1_IT_CNAF"]
    assert cnaf.job_rates == (1.0,) * 6 + (0.4,) * 6 + (0.2,) * 6 + (0.1,) * 12
    assert cnaf.hold_rate_gbps == pytest.approx(10.8)
    assert rows["T1_US_FNAL"].job_rates == (2.0,) * 50
    assert rows["T1_US_FNAL"].duration_s(0) == 400


def test_rate_sets_reject_a_leftover_the_smallest_rate_cannot_fill(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,9.25\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="bands",
        matrix=matrix,
        plan={"rate_sets": {10: "0.4,0.1", "rest": [2]}},
    )
    with pytest.raises(PlanError, match="not a multiple of 0.1"):
        build_plan(load_config(yaml_path))


def test_uncapped_without_sidecar_is_impossible(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,100\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="uncapped",
        matrix=matrix,
        plan={"target_rate_gbps": 0},
    )
    with pytest.raises(PlanError, match="job list"):
        build_plan(load_config(yaml_path))
