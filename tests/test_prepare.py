"""tckestrel prepare: size unique file lists from a catalog."""

from __future__ import annotations

import csv
import logging
import re
from pathlib import Path

import pytest

from helpers import dump_controller
from tckestrel.campaign import load_links
from tckestrel.config import SLICE_BYTES, load_config
from tckestrel.log import configure
from tckestrel.plan import build_plan
from tckestrel.prepare import (
    BYTES_PER_JOB,
    JOB_RATE_GBPS,
    PrepareError,
    assign_cells,
    job_count,
    load_env_file,
    log_step,
    prepare_campaign,
    short_cells,
)
from tckestrel.replicas import FileRecord, ReplicaError, choose_disk_rse
from tckestrel.rucio_db import OracleCatalog


class ListCatalog:
    """In-memory catalog. Files are already largest-first."""

    def __init__(
        self,
        rses: dict[str, str],
        pools: dict[str, list[FileRecord]],
        attrs: dict[str, dict[str, str]] | None = None,
    ) -> None:
        self.rses = rses
        self.pools = pools
        self.attrs = attrs or {}
        self.asked: list[str] = []
        self.filters: list[str | None] = []

    def disk_rse(self, cms_site: str) -> str:
        try:
            return self.rses[cms_site]
        except KeyError as exc:
            raise PrepareError(f"no read-available disk RSE for {cms_site}") from exc

    def rse_attributes(self, rse: str) -> dict[str, str]:
        return dict(self.attrs.get(rse, {}))

    def iter_files(self, rse: str, tier_re: str | None = None):
        self.asked.append(rse)
        self.filters.append(tier_re)
        for record in self.pools.get(rse, []):
            if tier_re is not None and re.search(tier_re, record.lfn) is None:
                continue
            yield record


def _files(rse: str, n: int, size: int) -> list[FileRecord]:
    return [
        FileRecord(lfn=f"/store/mc/f{i}.root", size_bytes=size, rse=rse)
        for i in range(n)
    ]


def test_paced_lists_follow_the_rate_assigned_to_each_index(tmp_path: Path) -> None:
    """A faster job gets a larger list. A later index of the same rate does too."""
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.9\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={
            "duration_s": 8000,
            "target_rate_gbps": 0.1,
            "rate_sets": {10: [0.4, 0.1], "rest": [1]},
        },
    )
    # 1 job at 0.4 Gbps, then 5 at 0.1. The last of those five runs 9800 s.
    expected = (
        400_000_000_000,
        100_000_000_000,
        105_625_000_000,
        111_250_000_000,
        116_875_000_000,
        122_500_000_000,
    )
    rse = "T2_CH_CERN_Disk"
    files: list[FileRecord] = []
    for index, need in enumerate(expected):
        files.append(FileRecord(f"/store/mc/a{index}.root", need - 1, rse))
        files.append(FileRecord(f"/store/mc/b{index}.root", 1, rse))
    result = prepare_campaign(
        yaml_path,
        catalog=ListCatalog({"T2_CH_CERN": rse}, {rse: files}),
    )
    assert result.ok
    cell = result.cells[0]
    assert cell.n_jobs == 6
    assert [job.selected_bytes for job in cell.jobs] == list(expected)
    assert cell.jobs[0].selected_bytes > cell.jobs[1].selected_bytes
    assert cell.jobs[-1].selected_bytes > cell.jobs[1].selected_bytes
    assert cell.bytes_label() == expected[0]
    assert cell.target_bytes() == sum(expected)
    text = (tmp_path / "prepare" / "links.csv").read_text(encoding="utf-8")
    assert f",6,{expected[0]}," in text
    assert f",{sum(expected)}," in text


def test_uncapped_lists_stay_100gb_when_duration_is_short(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,1\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0, "duration_s": 60},
    )
    rse = "T2_CH_CERN_Disk"
    short = prepare_campaign(
        yaml_path,
        catalog=ListCatalog(
            {"T2_CH_CERN": rse},
            {rse: [FileRecord("/store/mc/short.root", SLICE_BYTES - 1, rse)]},
        ),
    )
    assert short.cells[0].shortfall is True
    assert short.cells[0].n_jobs == 0
    full = prepare_campaign(
        yaml_path,
        catalog=ListCatalog(
            {"T2_CH_CERN": rse},
            {rse: [FileRecord("/store/mc/full.root", SLICE_BYTES, rse)]},
        ),
    )
    assert full.ok
    assert full.cells[0].n_jobs == 1
    assert full.cells[0].jobs[0].selected_bytes == SLICE_BYTES


def test_job_count_is_rate_divided_by_100_mbps() -> None:
    assert JOB_RATE_GBPS == 0.1
    assert BYTES_PER_JOB == 100_000_000_000
    assert job_count(100) == 1000
    assert job_count(0.3) == 3


def test_job_count_rejects_a_rate_that_is_not_a_multiple_of_100_mbps() -> None:
    with pytest.raises(PrepareError, match="0.15"):
        job_count(0.15)


def test_job_count_follows_the_configured_target_rate() -> None:
    assert job_count(0.15, 0.05) == 3
    with pytest.raises(PrepareError, match="must be > 0"):
        job_count(0.2, 0)


def test_assign_cells_skips_lfns_a_queued_job_holds() -> None:
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {
            rse: [
                FileRecord(lfn="/store/mc/held.root", size_bytes=100, rse=rse),
                FileRecord(lfn="/store/mc/a.root", size_bytes=100, rse=rse),
                FileRecord(lfn="/store/mc/b.root", size_bytes=100, rse=rse),
            ]
        },
    )
    cells = assign_cells(
        [("T2_CH_CERN", "T1_US_FNAL", 0.2)],
        catalog,
        bytes_per_job=100,
        target_rate_gbps=0.1,
        held={"T2_CH_CERN": {"/store/mc/held.root"}},
    )
    assert cells[0].shortfall is False
    lfns = [row.lfn for job in cells[0].jobs for row in job.files]
    assert lfns == ["/store/mc/a.root", "/store/mc/b.root"]


def test_target_zero_keeps_only_complete_lists() -> None:
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog({"T2_CH_CERN": rse}, {rse: _files(rse, 5, 100)})
    cells = assign_cells(
        [("T2_CH_CERN", "T1_US_FNAL", 0.4)],
        catalog,
        bytes_per_job=200,
        target_rate_gbps=0,
    )
    assert cells[0].shortfall is False
    assert cells[0].n_jobs == 2
    assert cells[0].selected_bytes == 400


def test_rate_zero_stops_after_the_first_complete_list(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = tmp_path / "T2_CH_CERN__T1_US_FNAL"
    directory.mkdir(parents=True)
    for name in ("job_0.csv", "job_1.csv"):
        (directory / name).write_text(
            "lfn,bytes,rse\n/store/a.root,10,R\n", encoding="utf-8"
        )
    calls: list[str] = []
    import tckestrel.prepare as prepare_mod

    real = prepare_mod._list_bytes

    def wrapped(path: Path) -> int:
        calls.append(path.name)
        return real(path)

    monkeypatch.setattr(prepare_mod, "_list_bytes", wrapped)
    short = short_cells(
        tmp_path,
        [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
        bytes_per_job=10,
        target_rate_gbps=0,
    )
    assert short == []
    assert calls == ["job_0.csv"]


def test_prepare_replaces_job_lists_from_an_earlier_run(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.3\n", encoding="utf-8")
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1},
    )
    rse = "T2_CH_CERN_Disk"
    # Each list has to meet the largest index at 0.1 Gbps over 8000 s.
    fill = 122_500_000_000
    first = prepare_campaign(
        yaml_path,
        catalog=ListCatalog({"T2_CH_CERN": rse}, {rse: _files(rse, 6, fill)}),
        bytes_per_job=fill,
    )
    assert first.ok
    assert (out / "T2_CH_CERN__T1_US_FNAL" / "job_2.csv").is_file()
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    second = prepare_campaign(
        yaml_path,
        catalog=ListCatalog({"T2_CH_CERN": rse}, {rse: _files(rse, 4, fill)}),
        bytes_per_job=fill,
    )
    assert second.ok
    assert second.cells[0].n_jobs == 2
    assert not (out / "T2_CH_CERN__T1_US_FNAL" / "job_2.csv").exists()
    planned = build_plan(load_config(yaml_path))
    assert planned[0].n_jobs == 2
    assert len(planned[0].file_slices) == 2


def test_prepare_lists_feed_the_plan(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1},
    )
    rse = "T2_CH_CERN_Disk"
    fill = 122_500_000_000
    catalog = ListCatalog(
        {"T2_CH_CERN": rse}, {rse: _files(rse, 4, fill // 2)}
    )
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=fill)
    assert result.ok
    link = load_links(out)[("T2_CH_CERN", "T1_US_FNAL")]
    assert link.n_files == 4
    assert link.job_list.is_dir()
    planned = build_plan(load_config(yaml_path))
    assert planned[0].n_jobs == 2
    assert planned[0].job_rate_gbps == 0.1
    assert planned[0].missing is False
    assert len(planned[0].file_slices) == 2


def test_target_zero_plan_counts_the_prepared_lists(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.4\n", encoding="utf-8")
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0},
    )
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog({"T2_CH_CERN": rse}, {rse: _files(rse, 5, 100)})
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert result.ok
    assert result.cells[0].n_jobs == 2
    planned = build_plan(load_config(yaml_path))
    assert planned[0].n_jobs == 2
    assert planned[0].job_rate_gbps == 0.0


def test_choose_disk_rse_uses_the_site_name_when_that_is_the_rse() -> None:
    assert choose_disk_rse("T2_CH_CERN", ["T2_CH_CERN"]) == "T2_CH_CERN"


def test_choose_disk_rse_uses_the_disk_suffix_when_that_is_the_rse() -> None:
    assert choose_disk_rse("T1_US_FNAL", ["T1_US_FNAL_Disk"]) == "T1_US_FNAL_Disk"


def test_choose_disk_rse_skips_test_temp_and_tape() -> None:
    assert (
        choose_disk_rse(
            "T2_CH_CERN",
            ["T2_CH_CERN", "T2_CH_CERN_Temp", "T2_CH_CERN_Test", "T2_CH_CERN_Tape"],
        )
        == "T2_CH_CERN"
    )


def test_choose_disk_rse_names_the_site_when_none_match() -> None:
    from tckestrel.replicas import ReplicaError

    with pytest.raises(ReplicaError, match="T2_CH_CERN"):
        choose_disk_rse("T2_CH_CERN", [])


def test_rucio_db_does_not_import_prepare() -> None:
    import tckestrel.rucio_db as rucio_db

    assert not hasattr(rucio_db, "PrepareError")
    source = Path(rucio_db.__file__).read_text(encoding="utf-8")
    assert "tckestrel.prepare" not in source


def test_assign_gives_each_job_a_disjoint_list(tmp_path: Path) -> None:
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {rse: _files(rse, 6, 100)},
    )
    cells = assign_cells(
        [("T2_CH_CERN", "T1_US_FNAL", 0.2)],
        catalog,
        bytes_per_job=250,
    )
    assert cells[0].n_jobs == 2
    assert cells[0].shortfall is False
    first = [row.lfn for row in cells[0].jobs[0].files]
    second = [row.lfn for row in cells[0].jobs[1].files]
    assert first == ["/store/mc/f0.root", "/store/mc/f1.root", "/store/mc/f2.root"]
    assert second == ["/store/mc/f3.root", "/store/mc/f4.root", "/store/mc/f5.root"]
    assert catalog.asked == [rse]


def test_assign_does_not_reuse_a_file_across_links_from_one_source() -> None:
    rse = "T1_US_FNAL_Disk"
    catalog = ListCatalog({"T1_US_FNAL": rse}, {rse: _files(rse, 3, 100)})
    cells = assign_cells(
        [
            ("T1_US_FNAL", "T2_CH_CERN", 0.1),
            ("T1_US_FNAL", "T1_DE_KIT", 0.1),
        ],
        catalog,
        bytes_per_job=200,
    )
    assert cells[0].shortfall is False
    assert cells[1].shortfall is True
    used = {row.lfn for row in cells[0].jobs[0].files}
    leaked = {row.lfn for job in cells[1].jobs for row in job.files}
    assert used.isdisjoint(leaked)


def test_load_env_file_does_not_override_the_process_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = tmp_path / ".env"
    env.write_text(
        "\n".join(
            [
                "# comment",
                "export TCKESTREL_RUCIO_DB_USER=from-file",
                "TCKESTREL_RUCIO_DB_PASSWORD=secret",
                'TCKESTREL_RUCIO_DB_DSN="host:1521/service"',
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("TCKESTREL_RUCIO_DB_USER", "already")
    monkeypatch.setenv("TCKESTREL_RUCIO_DB_PASSWORD", "")
    monkeypatch.delenv("TCKESTREL_RUCIO_DB_PASSWORD", raising=False)
    monkeypatch.setenv("TCKESTREL_RUCIO_DB_DSN", "")
    monkeypatch.delenv("TCKESTREL_RUCIO_DB_DSN", raising=False)
    load_env_file(env)
    assert __import__("os").environ["TCKESTREL_RUCIO_DB_USER"] == "already"
    assert __import__("os").environ["TCKESTREL_RUCIO_DB_PASSWORD"] == "secret"
    assert __import__("os").environ["TCKESTREL_RUCIO_DB_DSN"] == "host:1521/service"


def test_injected_catalog_replica_error_is_prepare_error(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
    )

    class Boom:
        def disk_rse(self, site: str) -> str:
            raise ReplicaError(f"no disk rse for {site}")

    with pytest.raises(PrepareError, match="no disk rse for T2_CH_CERN"):
        prepare_campaign(yaml_path, catalog=Boom())


def test_prepare_writes_per_job_lists_when_the_pool_covers_the_cell(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
    )
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog({ "T2_CH_CERN": rse }, {rse: _files(rse, 4, 150)})
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert result.ok
    job0 = (out / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv").read_text(encoding="utf-8")
    job1 = (out / "T2_CH_CERN__T1_US_FNAL" / "job_1.csv").read_text(encoding="utf-8")
    assert job0.startswith("lfn,bytes,rse\n")
    assert "/store/mc/f0.root,150,T2_CH_CERN_Disk" in job0
    assert "/store/mc/f0.root" not in job1
    links = (out / "links.csv").read_text(encoding="utf-8")
    assert "T2_CH_CERN,T1_US_FNAL,0.2,T2_CH_CERN_Disk,2,200" in links
    assert "false" in links
    assert (out / "prepare_summary.json").is_file()


def test_prepare_writes_nothing_when_a_cell_is_short(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    out = tmp_path / "prepare"
    out.mkdir()
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
    )
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog({"T2_CH_CERN": rse}, {rse: _files(rse, 1, 50)})
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert not result.ok
    assert result.cells[0].shortfall
    assert list(out.iterdir()) == []


class _Cursor:
    def __init__(self, source: object, conn: "_Conn") -> None:
        self.source = source
        self.conn = conn
        self.rows: list[tuple] = []
        self.sql = ""
        self.binds: dict | None = None
        self.pending: list[tuple] = []
        self.closed = False

    def execute(self, sql: str, binds: dict | None = None) -> None:
        self.sql = sql
        self.binds = binds
        self.conn.sql.append(sql)
        self.conn.binds.append(binds)
        if callable(self.source):
            self.rows = self.source(sql, binds)
        else:
            self.rows = list(self.source)  # type: ignore[arg-type]
        self.pending = list(self.rows)

    def fetchall(self) -> list[tuple]:
        return self.rows

    def fetchmany(self, size: int = 1000) -> list[tuple]:
        batch = self.pending[:size]
        self.pending = self.pending[size:]
        return batch

    def close(self) -> None:
        self.closed = True


class _Conn:
    def __init__(self, rows: object) -> None:
        self.rows = rows
        self.sql: list[str] = []
        self.binds: list[dict | None] = []
        self.cursor_obj = _Cursor(rows, self)

    def cursor(self) -> _Cursor:
        self.cursor_obj = _Cursor(self.rows, self)
        return self.cursor_obj


def test_oracle_catalog_queries_the_cms_schema_by_site() -> None:
    conn = _Conn([("T2_CH_CERN_Disk", "DISK", "real")])
    catalog = OracleCatalog(conn)
    assert catalog.disk_rse("T2_CH_CERN") == "T2_CH_CERN_Disk"
    assert "cms_rucio_prod.rses" in conn.cursor_obj.sql
    assert conn.cursor_obj.binds == {"site": "T2_CH_CERN"}


def test_oracle_catalog_skips_rses_marked_test_temp_or_tape() -> None:
    conn = _Conn(
        [
            ("T2_CH_CERN", "DISK", "real"),
            ("T2_CH_CERN_Temp", "DISK", "temp"),
            ("T2_CH_CERN_Test", "DISK", "test"),
            ("T2_CH_CERN_Tape", "TAPE", "real"),
        ]
    )
    catalog = OracleCatalog(conn)
    assert catalog.disk_rse("T2_CH_CERN") == "T2_CH_CERN"


def test_oracle_catalog_reads_replicas_on_the_rse() -> None:
    conn = _Conn(
        [("/store/mc/a.root", 10), ("/store/mc/a.root", 10), ("/store/mc/b.root", 4)]
    )
    catalog = OracleCatalog(conn)
    found = list(catalog.iter_files("T2_CH_CERN"))
    assert [(row.lfn, row.size_bytes) for row in found] == [
        ("/store/mc/a.root", 10),
        ("/store/mc/b.root", 4),
    ]
    assert "replicas" in conn.sql[0]
    assert "lock_cnt > 0" in conn.sql[0]
    assert "dataset_locks" not in conn.sql[0]
    assert "contents" not in conn.sql[0]
    assert conn.binds[0] == {"rse": "T2_CH_CERN"}
    assert conn.cursor_obj.closed


def test_db_credentials_name_every_missing_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    from tckestrel.rucio_db import db_credentials

    for name in (
        "TCKESTREL_RUCIO_DB_USER",
        "TCKESTREL_RUCIO_DB_PASSWORD",
        "TCKESTREL_RUCIO_DB_DSN",
    ):
        monkeypatch.delenv(name, raising=False)
    from tckestrel.rucio_db import RucioDbError

    with pytest.raises(RucioDbError, match="TCKESTREL_RUCIO_DB_PASSWORD"):
        db_credentials()


def test_prepare_missing_keeps_existing_lists_and_skips_their_files(tmp_path: Path) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "lfn,bytes,rse\n/store/mc/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {rse: [FileRecord("/store/mc/keep.root", 200, rse), *_files(rse, 2, 200)]},
    )
    prepare_missing(
        out,
        [("T2_CH_CERN", "T1_US_FNAL", 0.2)],
        catalog,
        bytes_per_job=200,
        target_rate_gbps=0.1,
    )
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    written = (cell / "job_1.csv").read_text(encoding="utf-8")
    assert "/store/mc/keep.root" not in written
    assert "f0.root" in written


def test_a_failed_cell_leaves_its_files_for_the_next_cell(tmp_path: Path) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog({"T2_CH_CERN": rse}, {rse: _files(rse, 1, 200)})
    with pytest.raises(PrepareError, match="T2_CH_CERN,T1_US_FNAL"):
        prepare_missing(
            out,
            [
                ("T2_CH_CERN", "T1_US_FNAL", 0.2),
                ("T2_CH_CERN", "T1_DE_KIT", 0.1),
            ],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
        )
    first = out / "T2_CH_CERN__T1_US_FNAL"
    second = out / "T2_CH_CERN__T1_DE_KIT"
    assert list(first.glob("job_*.csv")) == []
    written = (second / "job_0.csv").read_text(encoding="utf-8")
    assert "f0.root" in written
    links = (out / "links.csv").read_text(encoding="utf-8")
    assert "T1_DE_KIT" in links
    assert "T1_US_FNAL" not in links


def test_missing_disk_rse_is_one_warning_and_that_source_is_not_read(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A site with no read disk is one line. The other sources are still prepared."""
    from tckestrel.prepare import prepare_missing

    class Catalog(ListCatalog):
        def __init__(self) -> None:
            super().__init__(
                {"T2_CH_CERN": "T2_CH_CERN_Disk"},
                {"T2_CH_CERN_Disk": _files("T2_CH_CERN_Disk", 1, 200)},
            )
            self.lookups: list[str] = []

        def disk_rse(self, cms_site: str) -> str:
            self.lookups.append(cms_site)
            if cms_site == "T2_IN_TIFR":
                raise ReplicaError(f"no read-available disk RSE for {cms_site}")
            return super().disk_rse(cms_site)

    catalog = Catalog()
    out = tmp_path / "prepare"
    unread: set[str] = set()
    with caplog.at_level(logging.WARNING, logger="tckestrel.prepare"):
        prepare_missing(
            out,
            [
                ("T2_IN_TIFR", "T1_US_FNAL", 0.1),
                ("T2_IN_TIFR", "T1_DE_KIT", 0.1),
                ("T2_CH_CERN", "T1_US_FNAL", 0.1),
            ],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
            unread=unread,
        )
        prepare_missing(
            out,
            [("T2_IN_TIFR", "T1_US_FNAL", 0.1)],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
            unread=unread,
        )
    assert caplog.messages == [
        "no read-available disk RSE for T2_IN_TIFR; not reading from there"
    ]
    assert unread == {"T2_IN_TIFR"}
    assert catalog.lookups == ["T2_IN_TIFR", "T2_CH_CERN"]
    assert catalog.asked == ["T2_CH_CERN_Disk"]
    assert (out / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv").is_file()
    assert not (out / "T2_IN_TIFR__T1_US_FNAL").exists()
    assert not (out / "T2_IN_TIFR__T1_DE_KIT").exists()


def test_assign_cells_skips_a_source_with_no_read_disk(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Catalog(ListCatalog):
        def disk_rse(self, cms_site: str) -> str:
            if cms_site == "T2_IN_TIFR":
                raise ReplicaError(f"no read-available disk RSE for {cms_site}")
            return super().disk_rse(cms_site)

    rse = "T2_CH_CERN_Disk"
    catalog = Catalog({"T2_CH_CERN": rse}, {rse: _files(rse, 1, 200)})
    with caplog.at_level(logging.WARNING, logger="tckestrel.prepare"):
        cells = assign_cells(
            [
                ("T2_IN_TIFR", "T1_US_FNAL", 0.1),
                ("T2_CH_CERN", "T1_US_FNAL", 0.1),
            ],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
        )
    assert [cell.source for cell in cells] == ["T2_CH_CERN"]
    assert caplog.messages == [
        "no read-available disk RSE for T2_IN_TIFR; not reading from there"
    ]
    assert catalog.asked == [rse]


def test_a_later_miss_does_not_keep_reading_an_open_stream(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """AOD, then a miss on PREMIX, then AOD again must not drain the first stream."""

    class Catalog(ListCatalog):
        def __init__(self) -> None:
            rse = "T2_IN_TIFR"
            super().__init__(
                {"T2_IN_TIFR": rse},
                {
                    rse: [
                        FileRecord("/store/mc/AOD/a.root", 200, rse),
                        FileRecord("/store/mc/AOD/b.root", 200, rse),
                    ]
                },
            )
            self.lookups = 0

        def disk_rse(self, cms_site: str) -> str:
            self.lookups += 1
            if self.lookups > 1:
                raise ReplicaError(f"no read-available disk RSE for {cms_site}")
            return super().disk_rse(cms_site)

    catalog = Catalog()
    datasets = {
        ("T2_IN_TIFR", "T1_US_FNAL"): ("AOD",),
        ("T2_IN_TIFR", "T1_DE_KIT"): ("PREMIX",),
        ("T2_IN_TIFR", "T1_UK_RAL"): ("AOD",),
    }
    with caplog.at_level(logging.WARNING, logger="tckestrel.prepare"):
        cells = assign_cells(
            [
                ("T2_IN_TIFR", "T1_US_FNAL", 0.1),
                ("T2_IN_TIFR", "T1_DE_KIT", 0.1),
                ("T2_IN_TIFR", "T1_UK_RAL", 0.1),
            ],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
            datasets=datasets,
        )
    assert [cell.dest for cell in cells] == ["T1_US_FNAL"]
    lfns = [row.lfn for job in cells[0].jobs for row in job.files]
    assert lfns == ["/store/mc/AOD/a.root"]
    assert caplog.messages == [
        "no read-available disk RSE for T2_IN_TIFR; not reading from there"
    ]


def test_prepare_missing_stops_an_open_stream_after_a_later_miss(
    tmp_path: Path,
) -> None:
    from tckestrel.prepare import prepare_missing

    class Catalog(ListCatalog):
        def __init__(self) -> None:
            rse = "T2_IN_TIFR"
            super().__init__(
                {"T2_IN_TIFR": rse},
                {
                    rse: [
                        FileRecord("/store/mc/AOD/a.root", 200, rse),
                        FileRecord("/store/mc/AOD/b.root", 200, rse),
                    ]
                },
            )
            self.lookups = 0

        def disk_rse(self, cms_site: str) -> str:
            self.lookups += 1
            if self.lookups > 1:
                raise ReplicaError(f"no read-available disk RSE for {cms_site}")
            return super().disk_rse(cms_site)

    out = tmp_path / "prepare"
    prepare_missing(
        out,
        [
            ("T2_IN_TIFR", "T1_US_FNAL", 0.1),
            ("T2_IN_TIFR", "T1_DE_KIT", 0.1),
            ("T2_IN_TIFR", "T1_UK_RAL", 0.1),
        ],
        Catalog(),
        bytes_per_job=200,
        target_rate_gbps=0.1,
        datasets={
            ("T2_IN_TIFR", "T1_US_FNAL"): ("AOD",),
            ("T2_IN_TIFR", "T1_DE_KIT"): ("PREMIX",),
            ("T2_IN_TIFR", "T1_UK_RAL"): ("AOD",),
        },
    )
    written = (out / "T2_IN_TIFR__T1_US_FNAL" / "job_0.csv").read_text(encoding="utf-8")
    assert "/store/mc/AOD/a.root" in written
    assert "/store/mc/AOD/b.root" not in written
    assert not (out / "T2_IN_TIFR__T1_UK_RAL").exists()


def test_multiple_disk_rses_still_fail(tmp_path: Path) -> None:
    from tckestrel.prepare import prepare_missing

    class Catalog(ListCatalog):
        def disk_rse(self, cms_site: str) -> str:
            raise ReplicaError(f"multiple disk RSEs for {cms_site}: A, B")

    with pytest.raises(ReplicaError, match="multiple disk RSEs"):
        prepare_missing(
            tmp_path,
            [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
            Catalog({}, {}),
            bytes_per_job=200,
            target_rate_gbps=0.1,
        )


def test_prepare_missing_continues_after_a_cell_rate_is_not_a_multiple(
    tmp_path: Path,
) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog({"T2_CH_CERN": rse}, {rse: _files(rse, 1, 200)})
    with pytest.raises(PrepareError, match="0.15"):
        prepare_missing(
            out,
            [
                ("T2_CH_CERN", "T1_US_FNAL", 0.15),
                ("T2_CH_CERN", "T1_DE_KIT", 0.1),
            ],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
        )
    first = out / "T2_CH_CERN__T1_US_FNAL"
    second = out / "T2_CH_CERN__T1_DE_KIT"
    assert list(first.glob("job_*.csv")) == []
    written = (second / "job_0.csv").read_text(encoding="utf-8")
    assert "f0.root" in written
    links = (out / "links.csv").read_text(encoding="utf-8")
    assert "T1_DE_KIT" in links
    assert "T1_US_FNAL" not in links


def test_prepare_missing_records_a_link_for_lists_already_complete(tmp_path: Path) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    (cell / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/keep.root,200,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    prepare_missing(
        out,
        [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
        ListCatalog({}, {}),
        bytes_per_job=200,
        target_rate_gbps=0.1,
    )
    text = (out / "links.csv").read_text(encoding="utf-8")
    assert "T2_CH_CERN_Disk" in text
    assert "T2_CH_CERN" in text


def test_prepare_missing_records_a_link_when_the_rate_is_uncapped(tmp_path: Path) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    (cell / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/keep.root,200,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    prepare_missing(
        out,
        [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
        ListCatalog({}, {}),
        bytes_per_job=200,
        target_rate_gbps=0,
    )
    text = (out / "links.csv").read_text(encoding="utf-8")
    assert "T2_CH_CERN_Disk" in text


def test_complete_lists_without_a_link_row_stay_visible(
    tmp_path: Path,
) -> None:
    from tckestrel.desired import DesiredState
    from tckestrel.matrix import Cell
    from tckestrel.run import _running_cells

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    (cell / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/keep.root,100000000000,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
            )
        )
    )
    planned = _running_cells(
        config,
        DesiredState(
            name="2026-12-03T120000Z",
            state="running",
            reason="repair",
            cells=(Cell("T2_CH_CERN", "T1_US_FNAL", 0.1),),
        ),
    )
    assert planned[0].file_slices == ((0,),)
    assert "T2_CH_CERN_Disk" in (out / "links.csv").read_text(encoding="utf-8")


def test_prepare_missing_writes_nothing_when_the_catalog_runs_out(tmp_path: Path) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "lfn,bytes,rse\n/store/mc/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog({"T2_CH_CERN": rse}, {rse: _files(rse, 1, 50)})
    with pytest.raises(PrepareError, match="ran out"):
        prepare_missing(
            out,
            [("T2_CH_CERN", "T1_US_FNAL", 0.2)],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
        )
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    assert not (cell / "job_1.csv").exists()
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    yaml_path = dump_controller(tmp_path / "controller.yaml", matrix=matrix)
    with pytest.raises(PrepareError):
        prepare_campaign(yaml_path, catalog=ListCatalog({}, {}), bytes_per_job=200)


def test_log_step_is_info_without_a_hand_rolled_clock(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure("INFO")
    log_step("connecting to the Rucio database")
    err = capsys.readouterr().err.strip()
    assert err.endswith("INFO tckestrel.prepare: connecting to the Rucio database")


def test_log_step_is_hidden_at_warning(capsys: pytest.CaptureFixture[str]) -> None:
    configure("WARNING")
    log_step("connecting to the Rucio database")
    assert capsys.readouterr().err == ""


def test_prepare_keeps_the_winning_data_tier(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.1,0.1\n",
        encoding="utf-8",
    )
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        prepare={
            "datasets": [
                {"src_expression": "*", "dest_expression": "*", "types": "PREMIX"},
                {
                    "src_expression": "T2_CH_CERN",
                    "dest_expression": "T1_US_FNAL",
                    "types": "AOD",
                },
            ]
        },
    )
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {
            rse: [
                FileRecord("/store/mc/MINIAOD/m.root", 200, rse),
                FileRecord("/store/mc/AODSIM/s.root", 200, rse),
                FileRecord("/store/mc/AOD/a.root", 200, rse),
                FileRecord("/store/mc/PREMIX/p.root", 200, rse),
            ]
        },
    )
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert result.ok
    by_dest = {cell.dest: cell for cell in result.cells}
    assert [row.lfn for row in by_dest["T1_US_FNAL"].jobs[0].files] == [
        "/store/mc/AOD/a.root"
    ]
    assert [row.lfn for row in by_dest["T1_DE_KIT"].jobs[0].files] == [
        "/store/mc/PREMIX/p.root"
    ]
    assert catalog.filters == [
        "(^|/)(AOD)(/|$)",
        "(^|/)(PREMIX)(/|$)",
    ]
    text = (out / "links.csv").read_text(encoding="utf-8")
    assert "T1_US_FNAL" in text and ",AOD\n" in text
    assert ",PREMIX\n" in text


def test_uncapped_prepare_releases_a_discarded_tail_for_the_next_pair(
    tmp_path: Path,
) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.1,0.1\n",
        encoding="utf-8",
    )
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0},
        prepare={
            "datasets": [
                {
                    "src_expression": "*",
                    "dest_expression": "*",
                    "types": "AOD, AODSIM",
                },
                {
                    "src_expression": "T2_CH_CERN",
                    "dest_expression": "T1_US_FNAL",
                    "types": "AOD",
                },
            ]
        },
    )
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {
            rse: [
                FileRecord("/store/mc/AOD/big.root", 200, rse),
                FileRecord("/store/mc/AOD/tail.root", 100, rse),
                FileRecord("/store/mc/AODSIM/rest.root", 100, rse),
            ]
        },
    )
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert result.ok
    by_dest = {cell.dest: cell for cell in result.cells}
    fnal_lfns = [row.lfn for row in by_dest["T1_US_FNAL"].jobs[0].files]
    assert fnal_lfns == ["/store/mc/AOD/big.root"]
    kit_lfns = [row.lfn for row in by_dest["T1_DE_KIT"].jobs[0].files]
    assert kit_lfns == [
        "/store/mc/AOD/tail.root",
        "/store/mc/AODSIM/rest.root",
    ]
    assert "/store/mc/AOD/tail.root" not in fnal_lfns


def test_an_lfn_is_given_to_one_job_when_tier_queries_overlap(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.1,0.1\n",
        encoding="utf-8",
    )
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        prepare={
            "datasets": [
                {
                    "src_expression": "*",
                    "dest_expression": "*",
                    "types": "AOD, AODSIM",
                },
                {
                    "src_expression": "T2_CH_CERN",
                    "dest_expression": "T1_US_FNAL",
                    "types": "AOD",
                },
            ]
        },
    )
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {rse: [FileRecord("/store/mc/AOD/only.root", 200, rse)]},
    )
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    by_dest = {cell.dest: cell for cell in result.cells}
    assert [row.lfn for row in by_dest["T1_US_FNAL"].jobs[0].files] == [
        "/store/mc/AOD/only.root"
    ]
    assert by_dest["T1_DE_KIT"].shortfall is True
    assert by_dest["T1_DE_KIT"].jobs[0].files == []


def test_prepare_without_rules_refuses_lists_labeled_aod(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "lfn,bytes,rse\n/store/mc/AOD/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    (out / "links.csv").write_text(
        "source,dest,rate_gbps,rse,n_jobs,bytes_per_job,selected_bytes,"
        "target_bytes,shortfall,n_files,file_list,datasets\n"
        "T2_CH_CERN,T1_US_FNAL,0.1,T2_CH_CERN_Disk,1,200,200,200,false,1,"
        "T2_CH_CERN__T1_US_FNAL,AOD\n",
        encoding="utf-8",
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
    )
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {rse: [FileRecord("/store/mc/AOD/new.root", 200, rse)]},
    )
    with pytest.raises(PrepareError, match="AOD"):
        prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    assert catalog.asked == []


def test_prepare_missing_with_unrestricted_rules_and_blank_datasets_column(
    tmp_path: Path,
) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "lfn,bytes,rse\n/store/mc/AOD/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    (out / "links.csv").write_text(
        "source,dest,rate_gbps,rse,n_jobs,bytes_per_job,selected_bytes,"
        "target_bytes,shortfall,n_files,file_list,datasets\n"
        "T2_CH_CERN,T1_US_FNAL,0.2,T2_CH_CERN_Disk,1,200,200,200,false,1,"
        "T2_CH_CERN__T1_US_FNAL,\n",
        encoding="utf-8",
    )
    rse = "T2_CH_CERN_Disk"
    new_lfn = "/store/mc/AOD/new.root"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {rse: [FileRecord("/store/mc/AOD/keep.root", 200, rse), FileRecord(new_lfn, 200, rse)]},
    )
    unrestricted = {("T2_CH_CERN", "T1_US_FNAL"): ()}
    prepare_missing(
        out,
        [("T2_CH_CERN", "T1_US_FNAL", 0.2)],
        catalog,
        bytes_per_job=200,
        target_rate_gbps=0.1,
        datasets=unrestricted,
    )
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    written = (cell / "job_1.csv").read_text(encoding="utf-8")
    assert new_lfn in written
    text = (out / "links.csv").read_text(encoding="utf-8")
    assert "T2_CH_CERN,T1_US_FNAL,0.2" in text
    assert text.rstrip().endswith("T2_CH_CERN__T1_US_FNAL,")


def test_prepare_refuses_lists_prepared_for_a_different_tier(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "lfn,bytes,rse\n/store/mc/PREMIX/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    (out / "links.csv").write_text(
        "source,dest,rate_gbps,rse,n_jobs,bytes_per_job,selected_bytes,"
        "target_bytes,shortfall,n_files,file_list,datasets\n"
        "T2_CH_CERN,T1_US_FNAL,0.1,T2_CH_CERN_Disk,1,200,200,200,false,1,"
        "T2_CH_CERN__T1_US_FNAL,PREMIX\n",
        encoding="utf-8",
    )
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        prepare={
            "datasets": [
                {
                    "src_expression": "*",
                    "dest_expression": "*",
                    "types": "AOD",
                }
            ]
        },
    )
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {rse: [FileRecord("/store/mc/AOD/a.root", 200, rse)]},
    )
    with pytest.raises(PrepareError, match="PREMIX"):
        prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    assert catalog.asked == []


def _links_csv_with_datasets(rows: list[tuple[str, str, str]]) -> str:
    """Build links.csv text; third field is the datasets column value."""
    header = (
        "source,dest,rate_gbps,rse,n_jobs,bytes_per_job,selected_bytes,"
        "target_bytes,shortfall,n_files,file_list,datasets\n"
    )
    body = ""
    for source, dest, datasets in rows:
        sidecar = f"{source}__{dest}"
        body += (
            f"{source},{dest},0.1,T2_CH_CERN_Disk,1,200,200,200,false,1,"
            f"{sidecar},{datasets}\n"
        )
    return header + body


def test_guard_dataset_lists_raises_all_mismatches_with_pairs(
    tmp_path: Path,
) -> None:
    from tckestrel.prepare import guard_dataset_lists

    out = tmp_path / "prepare"
    for dest in ("T1_US_FNAL", "T1_DE_KIT", "T1_FR_CCIN2P3"):
        cell = out / f"T2_CH_CERN__{dest}"
        cell.mkdir(parents=True)
        (cell / "job_0.csv").write_text(
            "lfn,bytes,rse\n/store/mc/keep.root,200,T2_CH_CERN_Disk\n",
            encoding="utf-8",
        )
    (out / "links.csv").write_text(
        _links_csv_with_datasets(
            [
                ("T2_CH_CERN", "T1_US_FNAL", "AOD"),
                ("T2_CH_CERN", "T1_DE_KIT", "PREMIX"),
                ("T2_CH_CERN", "T1_FR_CCIN2P3", "PREMIX"),
            ]
        ),
        encoding="utf-8",
    )
    selection = {
        ("T2_CH_CERN", "T1_US_FNAL"): ("AOD",),
        ("T2_CH_CERN", "T1_DE_KIT"): ("AOD",),
        ("T2_CH_CERN", "T1_FR_CCIN2P3"): ("AOD",),
    }
    with pytest.raises(PrepareError) as excinfo:
        guard_dataset_lists(out, selection)
    exc = excinfo.value
    assert exc.pairs == (
        ("T2_CH_CERN", "T1_DE_KIT"),
        ("T2_CH_CERN", "T1_FR_CCIN2P3"),
    )
    text = str(exc)
    assert "T2_CH_CERN,T1_DE_KIT" in text
    assert "T2_CH_CERN,T1_FR_CCIN2P3" in text
    assert "T2_CH_CERN,T1_US_FNAL" not in text


def test_running_cells_reprepares_dataset_mismatches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tckestrel.desired import DesiredState
    from tckestrel.matrix import Cell
    from tckestrel.run import _running_cells

    out = tmp_path / "prepare"
    for dest, datasets in (
        ("T1_US_FNAL", "AOD"),
        ("T1_DE_KIT", "PREMIX"),
        ("T1_FR_CCIN2P3", "PREMIX"),
    ):
        cell = out / f"T2_CH_CERN__{dest}"
        cell.mkdir(parents=True)
        (cell / "job_0.csv").write_text(
            "lfn,bytes,rse\n/store/mc/keep.root,100000000000,T2_CH_CERN_Disk\n",
            encoding="utf-8",
        )
    (out / "links.csv").write_text(
        _links_csv_with_datasets(
            [
                ("T2_CH_CERN", "T1_US_FNAL", "AOD"),
                ("T2_CH_CERN", "T1_DE_KIT", "PREMIX"),
                ("T2_CH_CERN", "T1_FR_CCIN2P3", "PREMIX"),
            ]
        ),
        encoding="utf-8",
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL,T1_DE_KIT,T1_FR_CCIN2P3\nT2_CH_CERN,0.1,0.1,0.1\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "tckestrel.prepare.load_selection",
        lambda config, rows, universe=None: {
            ("T2_CH_CERN", "T1_US_FNAL"): ("AOD",),
            ("T2_CH_CERN", "T1_DE_KIT"): ("AOD",),
            ("T2_CH_CERN", "T1_FR_CCIN2P3"): ("AOD",),
        },
    )
    prepared: list[tuple[str, str]] = []

    def fake_prepare(config, rows, datasets=None, held=None, unread=None):
        from tckestrel.home import prepare_dir

        prepared.extend((source, dest) for source, dest, _rate in rows)
        root = prepare_dir(config.home)
        for source, dest, _rate in rows:
            directory = root / f"{source}__{dest}"
            directory.mkdir(parents=True, exist_ok=True)
            (directory / "job_0.csv").write_text(
                "lfn,bytes,rse\n/store/mc/AOD/new.root,100000000000,T2_CH_CERN_Disk\n",
                encoding="utf-8",
            )
        links = root / "links.csv"
        text = links.read_text(encoding="utf-8")
        for source, dest, _rate in rows:
            text = text.replace(
                f"{source}__{dest},PREMIX",
                f"{source}__{dest},AOD",
            )
        links.write_text(text, encoding="utf-8")

    monkeypatch.setattr("tckestrel.run._prepare_short", fake_prepare)
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
                prepare={
                    "datasets": [
                        {
                            "src_expression": "*",
                            "dest_expression": "*",
                            "types": "AOD",
                        }
                    ]
                },
            )
        )
    )
    planned = _running_cells(
        config,
        DesiredState(
            name="2026-12-05T120000Z",
            state="running",
            reason="repair",
            cells=(
                Cell("T2_CH_CERN", "T1_US_FNAL", 0.1),
                Cell("T2_CH_CERN", "T1_DE_KIT", 0.1),
                Cell("T2_CH_CERN", "T1_FR_CCIN2P3", 0.1),
            ),
        ),
    )
    by_dest = {cell.dest: cell for cell in planned}
    assert by_dest["T1_US_FNAL"].file_slices == ((0,),)
    assert "/store/mc/keep.root" in (
        out / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert prepared == [
        ("T2_CH_CERN", "T1_DE_KIT"),
        ("T2_CH_CERN", "T1_FR_CCIN2P3"),
    ]
    assert by_dest["T1_DE_KIT"].file_slices == ((0,),)
    assert "/store/mc/AOD/new.root" in (
        out / "T2_CH_CERN__T1_DE_KIT" / "job_0.csv"
    ).read_text(encoding="utf-8")
    assert by_dest["T1_FR_CCIN2P3"].file_slices == ((0,),)


def test_running_cells_plan_from_the_home(tmp_path: Path) -> None:
    from tckestrel.desired import DesiredState
    from tckestrel.matrix import Cell
    from tckestrel.run import _running_cells

    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
            )
        )
    )
    planned = _running_cells(
        config,
        DesiredState(
            name="2026-12-05T120000Z",
            state="running",
            reason="repair",
            cells=(Cell("T2_CH_CERN", "T1_US_FNAL", 0.1),),
        ),
    )
    assert len(planned) == 1
    assert planned[0].dest == "T1_US_FNAL"
    assert planned[0].lists_known is True


def test_active_pair_keeps_the_specific_rule_from_the_full_matrix(tmp_path: Path) -> None:
    from tckestrel.prepare import selection_for

    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.1,0.1\n",
        encoding="utf-8",
    )
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                prepare={
                    "datasets": [
                        {
                            "src_expression": "*",
                            "dest_expression": "*",
                            "types": "PREMIX",
                        },
                        {
                            "src_expression": "T2_CH_CERN",
                            "dest_expression": "T1_US_FNAL",
                            "types": "AOD",
                        },
                    ]
                },
            )
        )
    )
    catalog = ListCatalog(
        {
            "T2_CH_CERN": "T2_CH_CERN_Disk",
            "T1_US_FNAL": "T1_US_FNAL_Disk",
            "T1_DE_KIT": "T1_DE_KIT_Disk",
        },
        {},
    )
    active = [("T2_CH_CERN", "T1_US_FNAL", 0.1)]
    universe = [
        ("T2_CH_CERN", "T1_US_FNAL", 0.1),
        ("T2_CH_CERN", "T1_DE_KIT", 0.1),
    ]
    chosen = selection_for(config, catalog, active, universe=universe)
    assert chosen == {("T2_CH_CERN", "T1_US_FNAL"): ("AOD",)}
    with pytest.raises(PrepareError, match="neither set"):
        selection_for(config, catalog, active)


def test_running_cells_resolves_rules_against_the_adopted_matrix(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tckestrel.desired import DesiredState
    from tckestrel.matrix import Cell
    from tckestrel.run import _running_cells

    seen: dict[str, object] = {}

    def fake_load(config, rows, universe=None):
        seen["rows"] = rows
        seen["universe"] = universe
        return {("T2_CH_CERN", "T1_US_FNAL"): ("AOD",)}

    monkeypatch.setattr("tckestrel.prepare.load_selection", fake_load)
    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    (cell / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/keep.root,100000000000,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    (out / "links.csv").write_text(
        _links_csv_with_datasets([("T2_CH_CERN", "T1_US_FNAL", "AOD")]),
        encoding="utf-8",
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.1,0.1\n",
        encoding="utf-8",
    )
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
                prepare={
                    "datasets": [
                        {
                            "src_expression": "*",
                            "dest_expression": "*",
                            "types": "AOD",
                        }
                    ]
                },
            )
        )
    )
    planned = _running_cells(
        config,
        DesiredState(
            name="2026-12-05T120000Z",
            state="running",
            reason="repair",
            cells=(Cell("T2_CH_CERN", "T1_US_FNAL", 0.1),),
        ),
    )
    assert seen["rows"] == [("T2_CH_CERN", "T1_US_FNAL", 0.1)]
    assert seen["universe"] == [
        ("T2_CH_CERN", "T1_US_FNAL", 0.1),
        ("T2_CH_CERN", "T1_DE_KIT", 0.1),
    ]
    assert planned[0].file_slices == ((0,),)


def test_running_cells_does_not_submit_when_the_rule_check_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tckestrel.desired import DesiredState
    from tckestrel.matrix import Cell
    from tckestrel.run import _running_cells

    def fail_load(config, rows, universe=None):
        raise PrepareError("database connection failed")

    monkeypatch.setattr("tckestrel.prepare.load_selection", fail_load)
    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    (cell / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/keep.root,100,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    (out / "links.csv").write_text(
        _links_csv_with_datasets([("T2_CH_CERN", "T1_US_FNAL", "PREMIX")]),
        encoding="utf-8",
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0.1},
                prepare={
                    "datasets": [
                        {
                            "src_expression": "*",
                            "dest_expression": "*",
                            "types": "AOD",
                        }
                    ]
                },
            )
        )
    )
    planned = _running_cells(
        config,
        DesiredState(
            name="2026-12-05T120000Z",
            state="running",
            reason="repair",
            cells=(Cell("T2_CH_CERN", "T1_US_FNAL", 0.1),),
        ),
    )
    assert len(planned) == 1
    assert planned[0].file_slices == ()
    assert planned[0].lists_known is True
    assert (cell / "job_0.csv").is_file()


def test_oracle_attribute_query_failure_is_a_database_error() -> None:
    from tckestrel.rucio_db import RucioDbError

    def boom(sql: str, binds: dict | None) -> list[tuple]:
        raise RuntimeError("ORA-03113")

    catalog = OracleCatalog(_Conn(boom))
    with pytest.raises(RucioDbError, match="RSE attribute query failed"):
        catalog.rse_attributes("T1_US_FNAL_Disk")
    assert catalog.connection.cursor_obj.closed


def test_oracle_catalog_reads_rse_attributes() -> None:
    conn = _Conn([("tier", "1"), ("country", "US"), (None, "skip")])
    catalog = OracleCatalog(conn)
    assert catalog.rse_attributes("T1_US_FNAL_Disk") == {"tier": "1", "country": "US"}
    assert "rse_attr_map" in conn.sql[0]
    assert conn.binds[0] == {"rse": "T1_US_FNAL_Disk"}


def test_oracle_catalog_filters_replicas_with_the_tier_pattern() -> None:
    conn = _Conn([])
    catalog = OracleCatalog(conn)
    assert list(catalog.iter_files("T2_CH_CERN", "(^|/)(AOD)(/|$)")) == []
    assert "REGEXP_LIKE" in conn.sql[0]
    assert conn.binds[0]["tier_re"] == "(^|/)(AOD)(/|$)"
    assert conn.binds[0]["rse"] == "T2_CH_CERN"


def test_the_same_path_on_two_disks_is_prepared_for_both_sources(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL\nT2_CH_CERN,0.1\nT1_DE_KIT,0.1\n",
        encoding="utf-8",
    )
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
    )
    cern = "T2_CH_CERN_Disk"
    kit = "T1_DE_KIT_Disk"
    path = "/store/mc/a.root"
    catalog = ListCatalog(
        {"T2_CH_CERN": cern, "T1_DE_KIT": kit},
        {
            cern: [FileRecord(path, 200, cern)],
            kit: [FileRecord(path, 200, kit)],
        },
    )
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert result.ok
    by_source = {cell.source: cell for cell in result.cells}
    assert [row.lfn for row in by_source["T2_CH_CERN"].jobs[0].files] == [path]
    assert [row.lfn for row in by_source["T1_DE_KIT"].jobs[0].files] == [path]


def test_uncapped_prepare_assigns_the_same_path_on_two_disks(tmp_path: Path) -> None:
    matrix = tmp_path / "matrix.csv"
    matrix.write_text(
        "source,T1_US_FNAL\nT2_CH_CERN,0.1\nT1_DE_KIT,0.1\n",
        encoding="utf-8",
    )
    out = tmp_path / "prepare"
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0},
    )
    cern = "T2_CH_CERN_Disk"
    kit = "T1_DE_KIT_Disk"
    path = "/store/mc/a.root"
    catalog = ListCatalog(
        {"T2_CH_CERN": cern, "T1_DE_KIT": kit},
        {
            cern: [FileRecord(path, 200, cern)],
            kit: [FileRecord(path, 200, kit)],
        },
    )
    result = prepare_campaign(yaml_path, catalog=catalog, bytes_per_job=200)
    assert result.ok
    by_source = {cell.source: cell for cell in result.cells}
    assert [row.lfn for row in by_source["T2_CH_CERN"].jobs[0].files] == [path]
    assert [row.lfn for row in by_source["T1_DE_KIT"].jobs[0].files] == [path]


def test_a_missing_early_list_does_not_rebuild_a_complete_later_one(
    tmp_path: Path,
) -> None:
    """job_1.csv that already meets its target stays, even when job_0.csv is absent.

    The later list's LFNs stay reserved, so a catalog with only enough new
    bytes for the hole fills that hole and does not fail the whole cell.
    """
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    kept = "lfn,bytes,rse\n/store/mc/held.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_1.csv").write_text(kept, encoding="utf-8")
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {
            rse: [
                FileRecord("/store/mc/held.root", 200, rse),
                FileRecord("/store/mc/fresh.root", 200, rse),
            ]
        },
    )
    cells = [("T2_CH_CERN", "T1_US_FNAL", 0.2)]
    assert short_cells(out, cells, bytes_per_job=200, target_rate_gbps=0.1) == cells
    prepare_missing(
        out,
        cells,
        catalog,
        bytes_per_job=200,
        target_rate_gbps=0.1,
    )
    written = (cell / "job_0.csv").read_text(encoding="utf-8")
    assert "/store/mc/fresh.root" in written
    assert "/store/mc/held.root" not in written
    assert (cell / "job_1.csv").read_text(encoding="utf-8") == kept
    assert short_cells(out, cells, bytes_per_job=200, target_rate_gbps=0.1) == []
    link = load_links(out)[("T2_CH_CERN", "T1_US_FNAL")]
    assert link.n_files == 2
    assert link.selected_bytes == 400
    row = next(csv.DictReader((out / "links.csv").open(encoding="utf-8")))
    assert row["n_jobs"] == "2"


def test_replacing_a_short_list_does_not_count_it_twice(tmp_path: Path) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    (cell / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/short.root,100,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    kept = "lfn,bytes,rse\n/store/mc/held.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_1.csv").write_text(kept, encoding="utf-8")
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {
            rse: [
                FileRecord("/store/mc/short.root", 100, rse),
                FileRecord("/store/mc/held.root", 200, rse),
                FileRecord("/store/mc/fresh.root", 200, rse),
            ]
        },
    )
    prepare_missing(
        out,
        [("T2_CH_CERN", "T1_US_FNAL", 0.2)],
        catalog,
        bytes_per_job=200,
        target_rate_gbps=0.1,
    )
    assert "/store/mc/fresh.root" in (cell / "job_0.csv").read_text(encoding="utf-8")
    assert (cell / "job_1.csv").read_text(encoding="utf-8") == kept
    link = load_links(out)[("T2_CH_CERN", "T1_US_FNAL")]
    assert link.n_files == 2
    assert link.selected_bytes == 400
    row = next(csv.DictReader((out / "links.csv").open(encoding="utf-8")))
    assert row["n_jobs"] == "2"


def test_prepare_missing_reserves_a_path_only_among_one_sources_destinations(
    tmp_path: Path,
) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    listed = out / "T2_CH_CERN__T1_US_FNAL"
    listed.mkdir(parents=True)
    (listed / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/a.root,200,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    cern = "T2_CH_CERN_Disk"
    kit = "T1_DE_KIT_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": cern, "T1_DE_KIT": kit},
        {
            cern: [FileRecord("/store/mc/a.root", 200, cern)],
            kit: [FileRecord("/store/mc/a.root", 200, kit)],
        },
    )
    with pytest.raises(PrepareError, match="T2_CH_CERN,T1_DE_KIT"):
        prepare_missing(
            out,
            [
                ("T2_CH_CERN", "T1_DE_KIT", 0.1),
                ("T1_DE_KIT", "T1_US_FNAL", 0.1),
            ],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
        )
    other = out / "T2_CH_CERN__T1_DE_KIT"
    assert list(other.glob("job_*.csv")) == []
    written = (out / "T1_DE_KIT__T1_US_FNAL" / "job_0.csv").read_text(
        encoding="utf-8"
    )
    assert "/store/mc/a.root" in written


def test_prepare_missing_reserves_a_file_column_for_that_source_only(
    tmp_path: Path,
) -> None:
    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    listed = out / "T2_CH_CERN__T1_US_FNAL"
    listed.mkdir(parents=True)
    (listed / "job_0.csv").write_text(
        "file,bytes,rse\n/store/mc/a.root,200,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    cern = "T2_CH_CERN_Disk"
    kit = "T1_DE_KIT_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": cern, "T1_DE_KIT": kit},
        {
            cern: [FileRecord("/store/mc/a.root", 200, cern)],
            kit: [FileRecord("/store/mc/a.root", 200, kit)],
        },
    )
    with pytest.raises(PrepareError, match="T2_CH_CERN,T1_DE_KIT"):
        prepare_missing(
            out,
            [
                ("T2_CH_CERN", "T1_DE_KIT", 0.1),
                ("T1_DE_KIT", "T1_US_FNAL", 0.1),
            ],
            catalog,
            bytes_per_job=200,
            target_rate_gbps=0.1,
        )
    other = out / "T2_CH_CERN__T1_DE_KIT"
    assert list(other.glob("job_*.csv")) == []
    written = (out / "T1_DE_KIT__T1_US_FNAL" / "job_0.csv").read_text(
        encoding="utf-8"
    )
    assert "/store/mc/a.root" in written


def test_a_job_file_without_a_links_row_is_not_a_tier_change(tmp_path: Path) -> None:
    from tckestrel.prepare import guard_dataset_lists, prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "lfn,bytes,rse\n/store/mc/AOD/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    selection = {("T2_CH_CERN", "T1_US_FNAL"): ("AOD",)}
    guard_dataset_lists(out, selection)
    prepare_missing(
        out,
        [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
        ListCatalog({}, {}),
        bytes_per_job=200,
        target_rate_gbps=0.1,
        datasets=selection,
    )
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    assert (out / "links.csv").read_text(encoding="utf-8").rstrip().endswith(",AOD")


def test_an_unrecorded_job_file_with_the_wrong_tier_is_refused(tmp_path: Path) -> None:
    from tckestrel.prepare import guard_dataset_lists, prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "lfn,bytes,rse\n/store/mc/AOD/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    selection = {("T2_CH_CERN", "T1_US_FNAL"): ("MINIAOD",)}
    with pytest.raises(PrepareError, match="no datasets row") as excinfo:
        guard_dataset_lists(out, selection)
    assert excinfo.value.pairs == (("T2_CH_CERN", "T1_US_FNAL"),)
    with pytest.raises(PrepareError, match="MINIAOD"):
        prepare_missing(
            out,
            [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
            ListCatalog({}, {}),
            bytes_per_job=200,
            target_rate_gbps=0.1,
            datasets=selection,
        )
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    assert not (out / "links.csv").exists()


def test_an_unrecorded_file_column_matching_the_tier_is_kept(tmp_path: Path) -> None:
    from tckestrel.prepare import guard_dataset_lists, prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "file,bytes,rse\n/store/mc/AOD/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    selection = {("T2_CH_CERN", "T1_US_FNAL"): ("AOD",)}
    guard_dataset_lists(out, selection)
    prepare_missing(
        out,
        [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
        ListCatalog({}, {}),
        bytes_per_job=200,
        target_rate_gbps=0.1,
        datasets=selection,
    )
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    assert (out / "links.csv").read_text(encoding="utf-8").rstrip().endswith(",AOD")


def test_an_unrecorded_file_column_with_the_wrong_tier_is_refused(tmp_path: Path) -> None:
    from tckestrel.prepare import guard_dataset_lists, prepare_missing

    out = tmp_path / "prepare"
    cell = out / "T2_CH_CERN__T1_US_FNAL"
    cell.mkdir(parents=True)
    original = "file,bytes,rse\n/store/mc/AOD/keep.root,200,T2_CH_CERN_Disk\n"
    (cell / "job_0.csv").write_text(original, encoding="utf-8")
    selection = {("T2_CH_CERN", "T1_US_FNAL"): ("MINIAOD",)}
    with pytest.raises(PrepareError, match="no datasets row") as excinfo:
        guard_dataset_lists(out, selection)
    assert excinfo.value.pairs == (("T2_CH_CERN", "T1_US_FNAL"),)
    with pytest.raises(PrepareError, match="MINIAOD"):
        prepare_missing(
            out,
            [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
            ListCatalog({}, {}),
            bytes_per_job=200,
            target_rate_gbps=0.1,
            datasets=selection,
        )
    assert (cell / "job_0.csv").read_text(encoding="utf-8") == original
    assert not (out / "links.csv").exists()


def _datasets_before_job_file(monkeypatch: pytest.MonkeyPatch, out: Path) -> list[tuple[bool, str]]:
    import tckestrel.prepare as prepare_mod

    seen: list[tuple[bool, str]] = []
    real = prepare_mod._publish_job

    def spy(path: Path) -> None:
        if path.name == "job_0.csv":
            seen.append((path.is_file(), (out / "links.csv").read_text(encoding="utf-8")))
        real(path)

    monkeypatch.setattr(prepare_mod, "_publish_job", spy)
    return seen


def test_prepare_missing_records_datasets_before_the_job_file_is_visible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import csv

    from tckestrel.prepare import prepare_missing

    out = tmp_path / "prepare"
    seen = _datasets_before_job_file(monkeypatch, out)
    rse = "T2_CH_CERN_Disk"
    catalog = ListCatalog(
        {"T2_CH_CERN": rse},
        {rse: [FileRecord("/store/mc/AOD/a.root", 200, rse)]},
    )
    prepare_missing(
        out,
        [("T2_CH_CERN", "T1_US_FNAL", 0.1)],
        catalog,
        bytes_per_job=200,
        target_rate_gbps=0.1,
        datasets={("T2_CH_CERN", "T1_US_FNAL"): ("AOD",)},
    )
    assert seen
    visible, text = seen[0]
    assert visible is False
    assert list(csv.DictReader(text.splitlines()))[0]["datasets"] == "AOD"
    final = list(csv.DictReader((out / "links.csv").open(encoding="utf-8")))
    assert final[0]["datasets"] == "AOD"
    assert final[0]["n_jobs"] == "1"
    assert final[0]["n_files"] == "1"
    assert (out / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv").is_file()


def test_write_prepare_records_datasets_before_the_job_file_is_visible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import csv

    from tckestrel.prepare import AssignedCell, JobList, write_prepare

    out = tmp_path / "prepare"
    seen = _datasets_before_job_file(monkeypatch, out)
    rse = "T2_CH_CERN_Disk"
    write_prepare(
        out,
        [
            AssignedCell(
                source="T2_CH_CERN",
                dest="T1_US_FNAL",
                rate_gbps=0.1,
                rse=rse,
                jobs=[JobList([FileRecord("/store/mc/AOD/a.root", 200, rse)])],
                shortfall=False,
                datasets=("AOD",),
            )
        ],
        200,
    )
    assert seen
    visible, text = seen[0]
    assert visible is False
    assert list(csv.DictReader(text.splitlines()))[0]["datasets"] == "AOD"
    assert (out / "T2_CH_CERN__T1_US_FNAL" / "job_0.csv").is_file()


def test_partial_write_keeps_the_other_cell_in_the_plan(tmp_path: Path) -> None:
    import json

    from tckestrel.matrix import Cell
    from tckestrel.plan import plan_for_cells
    from tckestrel.prepare import AssignedCell, JobList, write_prepare

    out = tmp_path / "prepare"
    cern = out / "T2_CH_CERN__T1_US_FNAL"
    cern.mkdir(parents=True)
    (cern / "job_0.csv").write_text(
        "lfn,bytes,rse\n/store/mc/old.root,100000000000,T2_CH_CERN_Disk\n",
        encoding="utf-8",
    )
    (out / "links.csv").write_text(
        "source,dest,rate_gbps,rse,n_jobs,bytes_per_job,selected_bytes,"
        "target_bytes,shortfall,n_files,file_list,datasets\n"
        "T2_CH_CERN,T1_US_FNAL,0.1,T2_CH_CERN_Disk,1,100000000000,"
        "100000000000,100000000000,false,1,T2_CH_CERN__T1_US_FNAL,\n",
        encoding="utf-8",
    )
    (out / "prepare_summary.json").write_text(
        '{"job_rate_gbps": 0, "bytes_per_job": 100000000000, "cells": ['
        '{"source": "T2_CH_CERN", "dest": "T1_US_FNAL", "n_jobs": 1}'
        "]}\n",
        encoding="utf-8",
    )
    rse = "T2_US_UCSD_Disk"
    write_prepare(
        out,
        [
            AssignedCell(
                source="T2_US_UCSD",
                dest="T1_DE_KIT",
                rate_gbps=0.1,
                rse=rse,
                jobs=[JobList([FileRecord("/store/mc/kept.root", 100_000_000_000, rse)])],
                shortfall=False,
            )
        ],
        100_000_000_000,
        target_rate_gbps=0,
        retain_other_rows=True,
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    config = load_config(
        str(
            dump_controller(
                tmp_path / "controller.yaml",
                matrix=matrix,
                plan={"target_rate_gbps": 0},
            )
        )
    )
    planned = plan_for_cells(config, [Cell("T2_CH_CERN", "T1_US_FNAL", 0.1)])
    assert planned[0].n_jobs == 1
    assert len(planned[0].file_slices) == 1
    summary = json.loads((out / "prepare_summary.json").read_text(encoding="utf-8"))
    assert {cell["source"] for cell in summary["cells"]} == {"T2_CH_CERN", "T2_US_UCSD"}
