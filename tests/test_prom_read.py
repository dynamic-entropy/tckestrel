"""Rates from xrdhover_{job_id}.prom, not from ClassAds."""

from pathlib import Path

from tckestrel.chirp_cleanup import cleanup_prom_files
from tckestrel.prom_read import attach_prom, parse_prom_text
from tckestrel.scheduler import JobRecord, campaign_token

JOB_ID = "T2_CH_CERN__T1_UK_RAL__0"


def _job(**overrides: object) -> JobRecord:
    fields: dict[str, object] = {
        "id": "1.0",
        "status": "Running",
        "dest": "T1_UK_RAL",
        "source": "T2_CH_CERN",
        "campaign_id": "x",
        "run_id": "T2_CH_CERN__T1_UK_RAL",
        "job_id": JOB_ID,
    }
    fields.update(overrides)
    return JobRecord(**fields)  # type: ignore[arg-type]


def test_parse_prom_text_sums_errors_and_sessions() -> None:
    fields = parse_prom_text(
        "\n".join(
            [
                "# HELP xrdhover_achieved_rate_bytes rate",
                'xrdhover_bytes_read_total{job_id="j"} 1000',
                'xrdhover_sessions_total{job_id="j",result="ok"} 4',
                'xrdhover_sessions_total{job_id="j",result="fail"} 1',
                'xrdhover_target_rate_bytes{job_id="j"} 12500000',
                'xrdhover_achieved_rate_bytes{job_id="j"} 12000000',
                'xrdhover_errors_total{job_id="j",class="timeout"} 2',
                'xrdhover_errors_total{job_id="j",class="auth"} 1',
                'xrdhover_inflight_reads{job_id="j"} 3',
            ]
        )
    )
    assert fields is not None
    assert fields["chirp_achieved_rate"] == 12000000
    assert fields["chirp_target_rate"] == 12500000
    assert fields["chirp_bytes_total"] == 1000
    assert fields["chirp_sessions_ok"] == 4
    assert fields["chirp_sessions_fail"] == 1
    assert fields["chirp_errors_total"] == 3
    assert fields["chirp_inflight"] == 3


def test_parse_prom_text_without_errors_is_zero() -> None:
    fields = parse_prom_text('xrdhover_achieved_rate_bytes{job_id="j"} 1\n')
    assert fields is not None
    assert fields["chirp_errors_total"] == 0
    assert fields["chirp_bytes_total"] == 0


def test_parse_prom_text_without_achieved_rate_is_not_a_sample() -> None:
    assert parse_prom_text('xrdhover_bytes_read_total{job_id="j"} 10\n') is None


def test_attach_prom_overlays_the_matching_file_only(tmp_path: Path) -> None:
    (tmp_path / f"xrdhover_{JOB_ID}.prom").write_text(
        'xrdhover_achieved_rate_bytes{job_id="j"} 42\n',
        encoding="utf-8",
    )
    filled, kept = attach_prom(
        [_job(chirp_achieved_rate=1.0), _job(id="2.0", job_id=JOB_ID + "9", chirp_achieved_rate=5.0)],
        tmp_path,
    )
    assert filled.chirp_achieved_rate == 42
    assert kept.chirp_achieved_rate == 5.0


def test_attach_prom_leaves_a_file_without_a_rate(tmp_path: Path) -> None:
    (tmp_path / f"xrdhover_{JOB_ID}.prom").write_text(
        'xrdhover_bytes_read_total{job_id="j"} 10\n',
        encoding="utf-8",
    )
    filled = attach_prom([_job(chirp_achieved_rate=9.0)], tmp_path)[0]
    assert filled.chirp_achieved_rate == 9.0


def test_cleanup_keeps_another_campaign(tmp_path: Path) -> None:
    ours = tmp_path / "xrdhover_T2_CH_CERN__T1_UK_RAL__3.prom"
    theirs = tmp_path / "xrdhover_T2_US_UCSD__T1_DE_KIT__0.prom"
    ours.write_text("x\n", encoding="utf-8")
    theirs.write_text("x\n", encoding="utf-8")
    deleted = cleanup_prom_files(
        tmp_path,
        set(),
        only_run_ids=("T2_CH_CERN__T1_UK_RAL",),
    )
    assert deleted == [ours]
    assert not ours.exists()
    assert theirs.is_file()


def test_cleanup_keeps_the_same_link_for_another_campaign(tmp_path: Path) -> None:
    run = "T2_CH_CERN__T1_UK_RAL"
    ours = tmp_path / f"xrdhover_{run}__x__3.prom"
    theirs = tmp_path / f"xrdhover_{run}__other__0.prom"
    unseen = tmp_path / f"xrdhover_{run}__1.prom"
    ours.write_text("x\n", encoding="utf-8")
    theirs.write_text("x\n", encoding="utf-8")
    unseen.write_text("x\n", encoding="utf-8")
    deleted = cleanup_prom_files(
        tmp_path,
        set(),
        only_run_ids=(run,),
        campaign_id="x",
    )
    assert deleted == [ours]
    assert not ours.exists()
    assert theirs.is_file()
    assert unseen.is_file()


def test_campaign_token_keeps_slash_and_underscore_apart(tmp_path: Path) -> None:
    assert campaign_token("cern-fnal") == "cern-fnal"
    assert campaign_token("a/b") == "a_sb"
    assert campaign_token("a_b") == "a_ub"
    assert "__" not in campaign_token("a/b_c")
    run = "T2_CH_CERN__T1_UK_RAL"
    slash = tmp_path / f"xrdhover_{run}__{campaign_token('a/b')}__0.prom"
    under = tmp_path / f"xrdhover_{run}__{campaign_token('a_b')}__0.prom"
    slash.write_text("x\n", encoding="utf-8")
    under.write_text("x\n", encoding="utf-8")
    deleted = cleanup_prom_files(
        tmp_path,
        set(),
        only_run_ids=(run,),
        campaign_id="a/b",
    )
    assert deleted == [slash]
    assert under.is_file()


def test_a_cut_or_non_finite_number_is_not_a_sample(tmp_path: Path) -> None:
    for bad in ("1.2e", "nan", "inf", "-"):
        text = f'xrdhover_achieved_rate_bytes{{job_id="j"}} {bad}\n'
        assert parse_prom_text(text) is None
        (tmp_path / f"xrdhover_{JOB_ID}.prom").write_text(text, encoding="utf-8")
        assert attach_prom([_job()], tmp_path) == [_job()]


def test_a_file_that_is_not_text_is_not_a_sample(tmp_path: Path) -> None:
    (tmp_path / f"xrdhover_{JOB_ID}.prom").write_bytes(b"\xff\xfe\x00")
    assert attach_prom([_job()], tmp_path) == [_job()]
