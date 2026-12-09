from pathlib import Path

import pytest

from helpers import dump_controller, write_link_campaign
from tckestrel.config import load_config
from tckestrel.matrix import Cell
from tckestrel.plan import (
    PlanError,
    build_plan,
    has_missing,
    jobs_for_rate,
    plan_for_cells,
    slice_index_targets,
    slice_indexes,
)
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


def test_slice_index_targets_keep_the_100gb_groups() -> None:
    sizes = [60_000_000_000, 40_000_000_000, SLICE_BYTES, 10]
    assert slice_index_targets(sizes, (SLICE_BYTES, SLICE_BYTES)) == slice_indexes(sizes)
    hundred = 100_000_000_000
    assert slice_index_targets([hundred, hundred], (2 * hundred,)) == [[0, 1]]
    assert slice_index_targets([hundred], (2 * hundred,)) == []
    assert slice_index_targets(
        [hundred, hundred, 22_500_000_000],
        (hundred, 122_500_000_000),
    ) == [[0], [1, 2]]


def test_one_csv_fills_its_index_from_several_rows(tmp_path: Path) -> None:
    """Two 100 GB rows fill one 0.1 Gbps job that runs for 16000 s (200 GB)."""
    from tckestrel.campaign import Link
    from tckestrel.plan import _from_cell

    hundred = 100_000_000_000
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"duration_s": 16000, "target_rate_gbps": 0.1},
    )
    job = tmp_path / "files.csv"
    job.write_text(
        "lfn,bytes,rse\n"
        f"/store/a.root,{hundred},T2_CH_CERN_Disk\n"
        f"/store/b.root,{hundred},T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    link = Link(
        source="T2_CH_CERN",
        dest="T1_US_FNAL",
        rate_gbps=0.1,
        rse="T2_CH_CERN_Disk",
        file_list="files.csv",
        n_files=2,
        selected_bytes=2 * hundred,
        target_bytes=2 * hundred,
        shortfall=False,
        job_list=job,
    )
    cell = _from_cell(
        0.1,
        "T2_CH_CERN",
        "T1_US_FNAL",
        load_config(yaml_path),
        link,
        missing=False,
    )
    assert cell.n_jobs == 1
    assert cell.bytes_at(0) == 200_000_000_000
    assert cell.file_slices == ((0, 1),)

    short = tmp_path / "short.csv"
    short.write_text(
        f"lfn,bytes,rse\n/store/a.root,{hundred},T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    with pytest.raises(PlanError, match=r"index 0 needs 200000000000"):
        _from_cell(
            0.1,
            "T2_CH_CERN",
            "T1_US_FNAL",
            load_config(yaml_path),
            Link(
                source="T2_CH_CERN",
                dest="T1_US_FNAL",
                rate_gbps=0.1,
                rse="T2_CH_CERN_Disk",
                file_list="short.csv",
                n_files=1,
                selected_bytes=hundred,
                target_bytes=hundred,
                shortfall=False,
                job_list=short,
            ),
            missing=False,
        )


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
    assert kit.duration_s(0) == 8000
    assert kit.bytes_at(0) == 400_000_000_000
    assert kit.duration_s(17) == 9800
    assert kit.bytes_at(17) == 490_000_000_000
    assert kit.duration_s(18) == 8000
    assert kit.bytes_at(18) == 100_000_000_000
    assert kit.duration_s(37) == 9800
    assert kit.bytes_at(37) == 122_500_000_000
    cnaf = rows["T1_IT_CNAF"]
    assert cnaf.job_rates == (1.0,) * 6 + (0.4,) * 6 + (0.2,) * 6 + (0.1,) * 12
    assert cnaf.hold_rate_gbps == pytest.approx(10.8)
    assert cnaf.bytes_at(0) == 1_000_000_000_000
    assert cnaf.bytes_at(6) == 400_000_000_000
    assert rows["T1_US_FNAL"].job_rates == (2.0,) * 50
    assert rows["T1_US_FNAL"].duration_s(0) == 8000
    assert rows["T1_US_FNAL"].bytes_at(0) == 2_000_000_000_000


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


def test_a_short_paced_list_is_not_a_full_index(tmp_path: Path) -> None:
    """100 GB does not fill one 0.4 Gbps job that runs for 8000 s (400 GB)."""
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.4\n", encoding="utf-8")
    write_link_campaign(
        tmp_path, n_files=1, file_bytes=100_000_000_000, rate_gbps=0.4
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="short-bytes",
        matrix=matrix,
        plan={"duration_s": 8000, "target_rate_gbps": 0.4},
    )
    config = load_config(yaml_path)
    with pytest.raises(
        PlanError,
        match=r"job_0.csv has 100000000000 bytes; index 0 needs 400000000000",
    ):
        build_plan(config)
    cell = plan_for_cells(config, [Cell("T2_CH_CERN", "T1_US_FNAL", 0.4)])[0]
    assert cell.n_jobs == 1
    assert cell.bytes_at(0) == 400_000_000_000
    assert cell.file_slices == ()


def test_a_short_later_list_is_not_shifted_forward(tmp_path: Path) -> None:
    """Index 1 stays index 1. A short job_1.csv does not become job 0."""
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    write_link_campaign(
        tmp_path, n_files=2, file_bytes=100_000_000_000, rate_gbps=0.2
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="short-suffix",
        matrix=matrix,
        plan={"duration_s": 8000, "target_rate_gbps": 0.1},
    )
    config = load_config(yaml_path)
    cell = plan_for_cells(config, [Cell("T2_CH_CERN", "T1_US_FNAL", 0.2)])[0]
    assert cell.n_jobs == 2
    assert cell.bytes_at(0) == 100_000_000_000
    assert cell.bytes_at(1) == 122_500_000_000
    assert cell.file_slices == ((0,),)
    with pytest.raises(PlanError, match=r"job_1.csv has 100000000000 bytes"):
        build_plan(config)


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
