"""The live home files, the versions saved from them, and the loop that adopts them."""

from __future__ import annotations

import signal
from pathlib import Path

import pytest
import yaml

from helpers import dump_controller, publish_snapshot, snapshot_controller
from tckestrel.cli import main
from tckestrel.config import load_config
from tckestrel.desired import (
    DesiredError,
    LiveConfig,
    load_desired,
    open_campaign,
    version_names,
)
from tckestrel.log import configure
from tckestrel.run import run_command

HEADER = "source,T1_US_FNAL\n"
MATRIX = HEADER + "T2_CH_CERN,0.1\n"


def _home(tmp_path: Path, **overrides: object) -> Path:
    (tmp_path / "rates.csv").write_text(MATRIX, encoding="utf-8")
    fields: dict = {
        "matrix": tmp_path / "rates.csv",
        "campaign_id": "camp",
        "plan": {"target_rate_gbps": 0.1},
        "submit": {"condor_pool": "pool.example", "condor_schedd": "schedd.example"},
    }
    fields.update(overrides)
    return dump_controller(tmp_path / "controller.yaml", **fields)


def _live(tmp_path: Path) -> LiveConfig:
    return LiveConfig(tmp_path, tmp_path / "controller.yaml")


def _set_rate(tmp_path: Path, rate: object) -> None:
    (tmp_path / "matrix.csv").write_text(f"{HEADER}T2_CH_CERN,{rate}\n", encoding="utf-8")


def _edit(path: Path, **changes: object) -> None:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw.update(changes)
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")


def _rates(live: LiveConfig) -> list[float]:
    assert live.current is not None
    return [cell.rate_gbps for cell in live.current.cells]


def test_first_start_saves_the_home_files_as_written(tmp_path: Path) -> None:
    controller = _home(tmp_path)
    controller.write_text(
        "# my notes\n" + controller.read_text(encoding="utf-8"), encoding="utf-8"
    )
    adopted = _live(tmp_path).start()
    version = tmp_path / "controlroom" / adopted.name
    assert (version / "controller.yaml").read_bytes() == controller.read_bytes()
    assert (tmp_path / "controlroom" / "latest").readlink() == Path(adopted.name)
    assert (adopted.state, adopted.reason) == ("running", "")
    assert adopted.config is not None
    assert adopted.config.matrix == (version / "matrix.csv").resolve()
    assert adopted.config.home == tmp_path.resolve()
    for path in (version, version / "controller.yaml", version / "matrix.csv"):
        assert path.stat().st_mode & 0o222 == 0


def test_an_edit_is_adopted_on_the_second_read(tmp_path: Path) -> None:
    _home(tmp_path)
    live = _live(tmp_path)
    first = live.start()
    assert live.poll() is first
    _set_rate(tmp_path, 0.2)
    assert live.poll().name == first.name
    second = live.poll()
    assert second.name > first.name
    assert _rates(live) == [0.2]
    assert live.poll() is second
    assert version_names(live.root) == [first.name, second.name]


def test_an_edit_still_changing_waits(tmp_path: Path) -> None:
    _home(tmp_path)
    live = _live(tmp_path)
    live.start()
    for rate in (0.2, 0.3, 0.4):
        _set_rate(tmp_path, rate)
        live.poll()
        assert _rates(live) == [0.1]
    live.poll()
    assert _rates(live) == [0.4]


def test_an_edit_undone_before_adoption_saves_nothing(tmp_path: Path) -> None:
    _home(tmp_path)
    live = _live(tmp_path)
    first = live.start()
    _set_rate(tmp_path, 0.2)
    live.poll()
    _set_rate(tmp_path, 0.1)
    live.poll()
    live.poll()
    assert version_names(live.root) == [first.name]


@pytest.mark.parametrize(
    ("name", "data", "message"),
    [
        ("controller.yaml", b"campaign_id: [\n", "controller.yaml"),
        ("controller.yaml", b"\xff", "controller.yaml"),
        ("controller.yaml", b"", "must be a mapping"),
        ("matrix.csv", b"\xff", "matrix.csv"),
        ("matrix.csv", b"", "first column"),
        ("matrix.csv", b"source,T1_US_FNAL\nT2_CH_CERN,0.15\n", "0.15"),
        ("matrix.csv", b"source,T1_US_FNAL\nT2_CH_CERN,fast\n", "non-numeric"),
        ("matrix.csv", None, "is missing"),
    ],
)
def test_a_bad_edit_keeps_the_version_in_force(
    tmp_path: Path,
    name: str,
    data: bytes | None,
    message: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _home(tmp_path)
    live = _live(tmp_path)
    first = live.start()
    path = tmp_path / name
    good = path.read_bytes()
    if data is None:
        path.unlink()
    else:
        path.write_bytes(data)
    caplog.clear()
    for _ in range(3):
        assert live.poll() is first
        assert message in live.error
    assert len([r for r in caplog.records if "rejected" in r.message]) == 1
    assert version_names(live.root) == [first.name]
    path.write_bytes(good)
    assert live.poll() is first
    assert live.error == ""


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"state": "sideways"}, "state must be"),
        ({"state": []}, "state must be"),
        ({"reason": ["a"]}, "reason must be text"),
        ({"matrix": "other.csv"}, "matrix must be matrix.csv"),
        ({"campaign_id": "other"}, "campaign_id changed"),
        ({"submit": {"prom_path": "p", "condor_pool": "pool.example"}}, "condor_schedd changed"),
        ({"plan": {"duration_s": 8000, "target_rate_gbps": float("nan")}}, "finite"),
    ],
)
def test_a_bad_setting_is_rejected(tmp_path: Path, changes: dict, message: str) -> None:
    controller = _home(tmp_path)
    live = _live(tmp_path)
    first = live.start()
    _edit(controller, **changes)
    live.poll()
    assert live.poll() is first
    assert message in live.error


def test_a_header_only_matrix_removes_every_link(tmp_path: Path) -> None:
    _home(tmp_path)
    live = _live(tmp_path)
    live.start()
    (tmp_path / "matrix.csv").write_text(HEADER, encoding="utf-8")
    live.poll()
    live.poll()
    assert _rates(live) == []


def test_the_home_matrix_may_be_an_absolute_path(tmp_path: Path) -> None:
    controller = _home(tmp_path)
    _edit(controller, matrix=str((tmp_path / "matrix.csv").resolve()))
    adopted = _live(tmp_path).start()
    assert adopted.config is not None
    assert adopted.config.matrix.parent.name == adopted.name


def test_a_bad_first_file_saves_nothing(tmp_path: Path) -> None:
    _home(tmp_path)
    _set_rate(tmp_path, 0.15)
    with pytest.raises(DesiredError, match="integer multiple"):
        _live(tmp_path).start()
    assert version_names(tmp_path / "controlroom") == []
    assert not (tmp_path / "controlroom" / "latest").exists()
    _set_rate(tmp_path, 0.1)
    _live(tmp_path).start()


def test_a_restart_adopts_an_edit_made_while_stopped(tmp_path: Path) -> None:
    _home(tmp_path)
    first = _live(tmp_path).start()
    again = _live(tmp_path)
    assert again.start().name == first.name
    _set_rate(tmp_path, 0.2)
    live = _live(tmp_path)
    assert live.start().name > first.name
    assert _rates(live) == [0.2]


def test_a_restart_with_a_bad_edit_resumes_the_saved_version(tmp_path: Path) -> None:
    controller = _home(tmp_path)
    first = _live(tmp_path).start()
    controller.write_text("campaign_id: [\n", encoding="utf-8")
    live = _live(tmp_path)
    assert live.start().name == first.name
    assert "controller.yaml" in live.error
    assert open_campaign().campaign_id == "camp"


def test_upgrade_copies_the_published_version_over_older_home_files(
    tmp_path: Path,
) -> None:
    controller = _home(tmp_path)
    old_controller = controller.read_bytes()
    room = tmp_path / "controlroom"
    publish_snapshot(
        room,
        matrix_text=HEADER + "T2_CH_CERN,0.5\n",
        controller_text=snapshot_controller(controller, state="paused", reason="hold"),
        stamp="2026-12-03T120000Z",
    )
    live = _live(tmp_path)
    adopted = live.start()
    assert (adopted.name, adopted.state) == ("2026-12-03T120000Z", "paused")
    assert _rates(live) == [0.5]
    assert "0.5" in (tmp_path / "matrix.csv").read_text(encoding="utf-8")
    [saved] = tmp_path.glob("matrix.csv.*.bak")
    assert saved.read_text(encoding="utf-8") == MATRIX
    [saved] = tmp_path.glob("controller.yaml.*.bak")
    assert saved.read_bytes() == old_controller
    # From here on the home files lead.
    _set_rate(tmp_path, 0.1)
    again = _live(tmp_path)
    again.start()
    assert _rates(again) == [0.1]


def test_upgrade_keeps_a_home_controller_that_only_differs_in_comments(
    tmp_path: Path,
) -> None:
    controller = _home(tmp_path)
    text = "# my notes\n" + controller.read_text(encoding="utf-8")
    controller.write_text(text, encoding="utf-8")
    publish_snapshot(
        tmp_path / "controlroom",
        matrix_text=MATRIX,
        controller_text=snapshot_controller(controller, state="running", reason="start"),
        stamp="2026-12-03T120000Z",
    )
    _live(tmp_path).start()
    assert controller.read_text(encoding="utf-8") == text
    assert list(tmp_path.glob("*.bak")) == []


def test_an_unreadable_published_version_is_an_error(tmp_path: Path) -> None:
    controller = _home(tmp_path)
    publish_snapshot(
        tmp_path / "controlroom",
        matrix_text=MATRIX,
        controller_text="state: running\nreason: x\n",
        stamp="2026-12-03T120000Z",
    )
    with pytest.raises(DesiredError):
        _live(tmp_path).start()
    with pytest.raises(DesiredError):
        load_desired(tmp_path / "controlroom", load_config(controller))


def test_the_loop_follows_edits_and_reports_a_rejected_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    configure("INFO")
    controller = _home(tmp_path)
    seen: list[tuple[list[float], bool]] = []

    def one_pass(*args: object, **kwargs: object) -> None:
        desired = kwargs["desired"]
        seen.append(
            ([cell.rate_gbps for cell in desired.cells], kwargs["config_rejected"])
        )

    def sleep(seconds: float) -> None:
        if len(seen) == 1:
            _set_rate(tmp_path, 0.2)
        if len(seen) == 3:
            controller.write_text("nope: [\n", encoding="utf-8")
        if len(seen) == 5:
            signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        None, run_once=False, dry_run=False, validate=False, sleep=sleep, clock=lambda: 0.0
    )
    assert code == 0
    assert seen == [
        ([0.1], False),
        ([0.1], False),
        ([0.2], False),
        ([0.2], True),
        ([0.2], True),
    ]
    assert "WARNING tckestrel.run: desired state rejected:" in capsys.readouterr().err


def test_first_bad_file_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    configure("INFO")
    _home(tmp_path).write_bytes(b"\xff")
    code = run_command(None, run_once=False, dry_run=False, validate=False)
    assert code == 2
    assert "ERROR tckestrel.run: controller.yaml" in capsys.readouterr().err


def test_diff_shows_links_settings_and_totals(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    controller = _home(tmp_path)
    (tmp_path / "matrix.csv").write_text(
        "source,T1_US_FNAL,T1_DE_KIT\nT2_CH_CERN,0.1,0.3\n", encoding="utf-8"
    )
    assert main(["diff"]) == 0
    assert "total: 0 -> 2 links" in capsys.readouterr().out
    _live(tmp_path).start()
    assert main(["diff"]) == 0
    assert capsys.readouterr().out == "no changes\n"
    (tmp_path / "matrix.csv").write_text(
        "source,T1_US_FNAL,T1_UK_RAL\nT2_CH_CERN,1,0.2\n", encoding="utf-8"
    )
    _edit(controller, plan={"duration_s": 9000, "target_rate_gbps": 0.1})
    assert main(["diff"]) == 0
    lines = [" ".join(line.split()) for line in capsys.readouterr().out.splitlines()]
    assert lines == [
        "- T2_CH_CERN T1_DE_KIT 0.3 -> 0 Gbps 3 -> 0 jobs",
        "+ T2_CH_CERN T1_UK_RAL 0 -> 0.2 Gbps 0 -> 2 jobs",
        "~ T2_CH_CERN T1_US_FNAL 0.1 -> 1 Gbps 1 -> 10 jobs",
        "~ plan.duration_s: 8000 -> 9000",
        "total: 2 -> 2 links, 0.4 -> 1.2 Gbps, 4 -> 12 jobs",
        "queued jobs keep their settings; new jobs use the new ones",
    ]
    _edit(controller, plan={"duration_s": 9000, "target_rate_gbps": 0.05})
    main(["diff"])
    assert "every queued job is replaced" in capsys.readouterr().out
    controller.write_text("nope: [\n", encoding="utf-8")
    assert main(["diff"]) == 2


def test_dry_run_reads_the_edited_files(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _home(tmp_path)
    _live(tmp_path).start()
    _set_rate(tmp_path, 0.7)
    main(["run", "--dry-run"])
    assert "0.7" in capsys.readouterr().out


def test_rollback_restores_the_earlier_version(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _home(tmp_path)
    live = _live(tmp_path)
    assert main(["rollback"]) == 2
    first = live.start().name
    assert main(["rollback"]) == 2
    _set_rate(tmp_path, 0.2)
    live.poll()
    second = live.poll().name
    _set_rate(tmp_path, 0.9)
    assert main(["rollback"]) == 0
    assert f"restored {first}" in capsys.readouterr().out
    [backup] = tmp_path.glob("matrix.csv.*.bak")
    assert "0.9" in backup.read_text(encoding="utf-8")
    live.poll()
    live.poll()
    assert _rates(live) == [0.1]
    assert main(["rollback", second]) == 0
    live.poll()
    live.poll()
    assert _rates(live) == [0.2]
    assert main(["rollback", "2020-01-01T000000Z"]) == 2


def test_rollback_ignores_an_uncommitted_old_draft(tmp_path: Path) -> None:
    _home(tmp_path)
    room = tmp_path / "controlroom"
    draft = room / "2020-01-01T000000Z"
    draft.mkdir(parents=True)
    (draft / "controller.yaml").write_text("half", encoding="utf-8")
    (room / "draft").symlink_to(draft.name)
    _live(tmp_path).start()
    assert draft.name not in version_names(room)
    assert main(["rollback"]) == 2


def test_status_shows_the_version_and_each_link(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel.scheduler import JobRecord

    controller = _home(tmp_path)
    _set_rate(tmp_path, 0.3)

    class Backend:
        def query(self, campaign_id: str) -> list[JobRecord]:
            return [
                JobRecord(
                    id=f"{index}.0",
                    status=status,
                    dest="T1_US_FNAL",
                    source="T2_CH_CERN",
                    campaign_id=campaign_id,
                    run_id="T2_CH_CERN__T1_US_FNAL",
                    job_id=f"j{index}",
                )
                for index, status in enumerate(("Running", "Idle", "Held"))
            ]

    monkeypatch.setattr("tckestrel.cli.open_backend", lambda config: Backend())
    assert main(["status"]) == 0
    assert "no version in force" in capsys.readouterr().out
    name = _live(tmp_path).start().name
    assert main(["status"]) == 0
    out = capsys.readouterr().out
    assert name in out and "in force" in out
    assert "T2_CH_CERN T1_US_FNAL 0.3 - 3 1 1 1" in " ".join(out.split())
    _set_rate(tmp_path, 0.4)
    main(["status"])
    assert "edited, not in force yet" in capsys.readouterr().out
    controller.write_text("nope: [\n", encoding="utf-8")
    main(["status"])
    assert "REJECTED: controller.yaml" in capsys.readouterr().out
