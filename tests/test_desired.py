"""Desired-state snapshots and the run loop that adopts them."""

from __future__ import annotations

import signal
from pathlib import Path

import pytest
import yaml

from helpers import dump_controller, snapshot_controller
from tckestrel.config import load_config
from tckestrel.desired import DesiredError, load_desired, publish_snapshot
from tckestrel.log import configure
from tckestrel.run import run_command


MATRIX = "source,T1_US_FNAL\nT2_CH_CERN,0.1\n"


def _thaw(path: Path) -> None:
    path.parent.chmod(path.parent.stat().st_mode | 0o200)
    path.chmod(path.stat().st_mode | 0o200)


def _bootstrap(tmp_path: Path, *, desired: Path, target_rate: float = 0.1) -> Path:
    lists = tmp_path / "prepare"
    lists.mkdir(exist_ok=True)
    (tmp_path / "startup.csv").write_text(MATRIX, encoding="utf-8")
    return dump_controller(
        tmp_path / "boot.yaml",
        matrix=tmp_path / "startup.csv",
        plan={"target_rate_gbps": target_rate},
        submit={"prom_path": str(tmp_path / "prom")},
    )


def _publish(
    boot: Path,
    desired: Path,
    *,
    matrix_text: str = MATRIX,
    state: str = "running",
    reason: str = "afternoon",
    stamp: str = "2026-12-03T161200Z",
    plan: dict | None = None,
    matrix: str = "matrix.csv",
) -> None:
    publish_snapshot(
        desired,
        matrix_text=matrix_text,
        controller_text=snapshot_controller(
            boot, state=state, reason=reason, plan=plan, matrix=matrix
        ),
        stamp=stamp,
    )


def test_publish_and_load_round_trip(tmp_path: Path) -> None:
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired)
    loaded = load_desired(desired, load_config(boot))
    assert loaded.name == "2026-12-03T161200Z"
    assert loaded.state == "running"
    assert loaded.reason == "afternoon"
    assert [(cell.source, cell.dest, cell.rate_gbps) for cell in loaded.cells] == [
        ("T2_CH_CERN", "T1_US_FNAL", 0.1)
    ]
    assert loaded.config is not None
    assert loaded.config.matrix == (desired / loaded.name / "matrix.csv").resolve()
    assert loaded.config.home == load_config(boot).home
    assert loaded.config.source_path == load_config(boot).source_path


def test_blank_reason_and_bad_state_are_rejected(tmp_path: Path) -> None:
    with pytest.raises(DesiredError, match="reason is empty"):
        publish_snapshot(
            tmp_path,
            matrix_text=MATRIX,
            controller_text="state: paused\nreason: '  '\n",
            stamp="2026-12-03T161200Z",
        )
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "controller.yaml").write_text(
        "state: sideways\nreason: no\n",
        encoding="utf-8",
    )
    (tmp_path / "latest").symlink_to(snapshot.name)
    boot = _bootstrap(tmp_path, desired=tmp_path)
    with pytest.raises(DesiredError, match="state must be"):
        load_desired(tmp_path, load_config(boot))


def test_load_rejects_a_list_state(tmp_path: Path) -> None:
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "controller.yaml").write_text(
        "state: []\nreason: hold\n", encoding="utf-8"
    )
    (tmp_path / "latest").symlink_to(snapshot.name)
    boot = _bootstrap(tmp_path, desired=tmp_path)
    with pytest.raises(DesiredError, match="state must be"):
        load_desired(tmp_path, load_config(boot))


def test_publish_rejects_a_list_state(tmp_path: Path) -> None:
    with pytest.raises(DesiredError, match="state must be"):
        publish_snapshot(
            tmp_path,
            matrix_text=MATRIX,
            controller_text=yaml.safe_dump({"state": [], "reason": "hold"}),
            stamp="2026-12-03T161400Z",
        )


def test_invalid_utf8_controller_is_rejected(tmp_path: Path) -> None:
    snapshot = tmp_path / "2026-12-03T161300Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "controller.yaml").write_bytes(b"\xff")
    (tmp_path / "latest").symlink_to(snapshot.name)
    boot = _bootstrap(tmp_path, desired=tmp_path)
    with pytest.raises(DesiredError, match="controller.yaml"):
        load_desired(tmp_path, load_config(boot))


def test_invalid_utf8_matrix_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, state="paused", reason="hold")
    matrix = desired / "2026-12-03T161200Z" / "matrix.csv"
    matrix.write_bytes(b"\xff")
    with pytest.raises(DesiredError, match="matrix.csv"):
        load_desired(desired, load_config(boot))


def test_an_unreadable_controller_file_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, state="paused", reason="hold")
    controller = desired / "2026-12-03T161200Z" / "controller.yaml"
    controller.chmod(0)
    try:
        with pytest.raises(DesiredError, match="controller.yaml"):
            load_desired(desired, load_config(boot))
    finally:
        controller.chmod(0o644)


def test_a_rate_that_is_not_a_multiple_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(
        boot,
        desired,
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.15\n",
        reason="bad rate",
    )
    with pytest.raises(DesiredError, match="0.15"):
        load_desired(desired, load_config(boot))
    _publish(
        boot,
        desired,
        matrix_text="source,T1_US_FNAL\nT2_CH_CERN,0.15\n",
        reason="uncapped",
        stamp="2026-12-03T161201Z",
        plan={"target_rate_gbps": 0},
    )
    loaded = load_desired(desired, load_config(boot))
    assert loaded.config is not None
    assert loaded.config.plan.target_rate_gbps == 0


def test_a_non_finite_rate_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(
        boot,
        desired,
        reason="not a rate",
        plan={"target_rate_gbps": float("nan")},
    )
    with pytest.raises(DesiredError, match="finite"):
        load_desired(desired, load_config(boot))


def test_a_changed_schedd_is_rejected(tmp_path: Path) -> None:
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    raw = yaml.safe_load(snapshot_controller(boot, state="running", reason="move"))
    raw["submit"]["condor_schedd"] = "other.cern.ch"
    publish_snapshot(
        desired,
        matrix_text=MATRIX,
        controller_text=yaml.safe_dump(raw),
        stamp="2026-12-03T161200Z",
    )
    with pytest.raises(DesiredError, match="condor_schedd"):
        load_desired(desired, load_config(boot))


def test_absolute_sibling_matrix_is_accepted(tmp_path: Path) -> None:
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    stamp = "2026-12-05T120000Z"
    _publish(boot, desired, stamp=stamp)
    snapshot = desired / stamp
    controller = snapshot / "controller.yaml"
    raw = yaml.safe_load(controller.read_text(encoding="utf-8"))
    raw["matrix"] = str((snapshot / "matrix.csv").resolve())
    controller.write_text(yaml.safe_dump(raw), encoding="utf-8")
    loaded = load_desired(desired, load_config(boot))
    assert loaded.config is not None
    assert loaded.config.matrix == (snapshot / "matrix.csv").resolve()
    assert loaded.config.home == tmp_path.resolve()


def test_matrix_must_name_the_sibling_file(tmp_path: Path) -> None:
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, matrix="other.csv")
    with pytest.raises(DesiredError, match="matrix.csv"):
        load_desired(desired, load_config(boot))


def test_snapshot_home_matches_the_boot_file(tmp_path: Path) -> None:
    lists = tmp_path / "prepare"
    lists.mkdir()
    desired = tmp_path / "controlroom"
    (tmp_path / "startup.csv").write_text(MATRIX, encoding="utf-8")
    boot = dump_controller(
        tmp_path / "boot.yaml",
        matrix=tmp_path / "startup.csv",
        plan={"target_rate_gbps": 0.1},
        submit={"prom_path": str(tmp_path / "prom")},
    )
    _publish(boot, desired)
    loaded = load_desired(desired, load_config(boot))
    assert loaded.config is not None
    assert loaded.config.home == load_config(boot).home


def test_next_pass_adopts_a_new_snapshot_and_keeps_a_bad_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    configure("INFO")
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, state="paused", reason="first", stamp="2026-12-03T120000Z")
    seen: list[str] = []

    def one_pass(*args: object, **kwargs: object) -> None:
        seen.append(kwargs["desired"].name)

    def sleep(seconds: float) -> None:
        if len(seen) == 1:
            _publish(
                boot,
                desired,
                state="paused",
                reason="second",
                stamp="2026-12-03T120100Z",
            )
            return
        if len(seen) == 2:
            bad = desired / "2026-12-03T120200Z"
            bad.mkdir()
            (bad / "matrix.csv").write_text("not,a,matrix\n", encoding="utf-8")
            (bad / "controller.yaml").write_bytes(b"\xff")
            pending = desired / "latest.new"
            pending.symlink_to(bad.name)
            pending.replace(desired / "latest")
            return
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(boot),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=sleep,
        clock=lambda: 0.0,
    )
    assert code == 0
    assert seen == [
        "2026-12-03T120000Z",
        "2026-12-03T120100Z",
        "2026-12-03T120100Z",
    ]
    assert "WARNING tckestrel.run: desired state rejected:" in capsys.readouterr().err


def test_first_unreadable_snapshot_exits_2(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure("INFO")
    desired = tmp_path / "controlroom"
    snapshot = desired / "2026-12-03T120000Z"
    snapshot.mkdir(parents=True)
    (snapshot / "matrix.csv").write_text(MATRIX, encoding="utf-8")
    (snapshot / "controller.yaml").write_bytes(b"\xff")
    (desired / "latest").symlink_to(snapshot.name)
    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    code = run_command(
        str(_bootstrap(tmp_path, desired=desired)),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=lambda seconds: None,
        clock=lambda: 0.0,
    )
    assert code == 2
    err = capsys.readouterr().err
    assert "ERROR tckestrel.run:" in err
    assert "controller.yaml" in err


def test_a_later_unreadable_snapshot_keeps_the_adopted_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure("INFO")
    desired = tmp_path / "controlroom"
    boot = _bootstrap(tmp_path, desired=desired)
    _publish(boot, desired, state="paused", reason="first", stamp="2026-12-03T120000Z")
    seen: list[str] = []

    def one_pass(*args: object, **kwargs: object) -> None:
        seen.append(kwargs["desired"].name)

    def sleep(seconds: float) -> None:
        if len(seen) == 1:
            bad = desired / "2026-12-03T120100Z"
            bad.mkdir()
            (bad / "matrix.csv").write_text(MATRIX, encoding="utf-8")
            (bad / "controller.yaml").write_bytes(b"\xff")
            pending = desired / "latest.new"
            pending.symlink_to(bad.name)
            pending.replace(desired / "latest")
            return
        signal.raise_signal(signal.SIGTERM)

    monkeypatch.setattr("tckestrel.run.open_backend", lambda config: object())
    monkeypatch.setattr("tckestrel.run._one_pass", one_pass)
    code = run_command(
        str(boot),
        run_once=False,
        dry_run=False,
        validate=False,
        sleep=sleep,
        clock=lambda: 0.0,
    )
    assert code == 0
    assert seen == ["2026-12-03T120000Z", "2026-12-03T120000Z"]
    assert "WARNING tckestrel.run: desired state rejected:" in capsys.readouterr().err


def _seed_home(tmp_path: Path) -> Path:
    matrix = tmp_path / "rates.csv"
    matrix.write_text(MATRIX, encoding="utf-8")
    return dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        campaign_id="home-campaign",
        plan={"target_rate_gbps": 0.1},
        submit={"condor_pool": "pool.example", "condor_schedd": "schedd.example"},
    )


def test_rejected_seed_leaves_latest_absent_for_a_retry(tmp_path: Path) -> None:
    from tckestrel.desired import seed_latest

    matrix = tmp_path / "rates.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.15\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1},
    )
    config = load_config(yaml_path)
    stamp = "2026-12-05T120000Z"
    with pytest.raises(DesiredError, match="integer multiple"):
        seed_latest(config, stamp=stamp)
    room = tmp_path / "controlroom"
    assert not (room / "latest").exists()
    assert not (room / stamp).exists()
    (tmp_path / "matrix.csv").write_text(
        "source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8"
    )
    seeded = seed_latest(config, stamp=stamp)
    assert seeded == room / stamp
    assert (room / "latest").readlink() == Path(stamp)


def test_latest_is_readable_after_the_seed_is_removed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from tckestrel.cli import main
    from tckestrel.desired import open_campaign, seed_latest

    yaml_path = _seed_home(tmp_path)
    seed_latest(load_config(yaml_path), stamp="2026-12-05T120000Z")
    yaml_path.write_text("campaign_id: [\n", encoding="utf-8")
    (tmp_path / "matrix.csv").unlink()
    code = main(["run", "--dry-run"])
    captured = capsys.readouterr()
    assert code == 0
    assert "T2_CH_CERN" in captured.out
    assert "T1_US_FNAL" in captured.out
    assert open_campaign().campaign_id == "home-campaign"


def test_a_later_snapshot_cannot_change_the_established_identity(tmp_path: Path) -> None:
    from tckestrel.desired import load_desired, open_campaign, publish_snapshot, seed_latest
    from tckestrel.home import controlroom

    yaml_path = _seed_home(tmp_path)
    seeded = seed_latest(load_config(yaml_path), stamp="2026-12-05T120000Z")
    assert seeded is not None
    yaml_path.unlink()
    (tmp_path / "matrix.csv").unlink()
    established = open_campaign()
    raw = yaml.safe_load((seeded / "controller.yaml").read_text(encoding="utf-8"))
    raw["campaign_id"] = "other-campaign"
    publish_snapshot(
        controlroom(tmp_path),
        matrix_text=MATRIX,
        controller_text=yaml.safe_dump(raw),
        stamp="2026-12-05T130000Z",
    )
    with pytest.raises(DesiredError, match="campaign_id changed"):
        load_desired(controlroom(tmp_path), established)


def test_open_draft_points_matrix_at_the_new_sibling(tmp_path: Path) -> None:
    from tckestrel.desired import commit_draft, open_draft, seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    seeded = seed_latest(config, stamp="2026-12-05T120000Z")
    assert seeded is not None
    controller = seeded / "controller.yaml"
    original = controller.read_text(encoding="utf-8")
    absolute = str((seeded / "matrix.csv").resolve())
    _thaw(controller)
    controller.write_text(
        original.replace("matrix: matrix.csv", f"matrix: {absolute}", 1),
        encoding="utf-8",
    )
    draft = open_draft(config, stamp="2026-12-05T130000Z")
    copied = (draft / "controller.yaml").read_text(encoding="utf-8")
    assert "matrix: matrix.csv\n" in copied
    assert absolute not in copied
    assert absolute in controller.read_text(encoding="utf-8")
    assert commit_draft(config) == draft


def test_open_draft_rewrites_quoted_and_block_matrix_values(tmp_path: Path) -> None:
    from tckestrel.desired import commit_draft, open_draft, seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    seeded = seed_latest(config, stamp="2026-12-05T120000Z")
    assert seeded is not None
    controller = seeded / "controller.yaml"
    original = controller.read_text(encoding="utf-8")
    absolute = str((seeded / "matrix.csv").resolve())
    _thaw(controller)
    controller.write_text(
        original.replace(
            "matrix: matrix.csv",
            f'"matrix": {absolute}  # pinned',
            1,
        ),
        encoding="utf-8",
    )
    draft = open_draft(config, stamp="2026-12-05T130000Z")
    copied = (draft / "controller.yaml").read_text(encoding="utf-8")
    assert '"matrix": matrix.csv  # pinned\n' in copied
    assert absolute not in copied
    assert commit_draft(config) == draft

    published = draft / "controller.yaml"
    own = str((draft / "matrix.csv").resolve())
    _thaw(published)
    published.write_text(
        published.read_text(encoding="utf-8").replace(
            '"matrix": matrix.csv  # pinned',
            f"matrix: |-\n  {own}",
            1,
        ),
        encoding="utf-8",
    )
    second = open_draft(config, stamp="2026-12-05T140000Z")
    block_copy = (second / "controller.yaml").read_text(encoding="utf-8")
    assert "matrix: matrix.csv\n" in block_copy
    assert own not in block_copy
    assert own in published.read_text(encoding="utf-8")
    assert commit_draft(config) == second


def test_open_draft_rewrites_an_aliased_matrix_where_it_is_written(tmp_path: Path) -> None:
    from tckestrel.desired import commit_draft, open_draft, seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    seeded = seed_latest(config, stamp="2026-12-05T120000Z")
    assert seeded is not None
    controller = seeded / "controller.yaml"
    original = controller.read_text(encoding="utf-8")
    absolute = str((seeded / "matrix.csv").resolve())
    _thaw(controller)
    controller.write_text(
        original.replace(
            "matrix: matrix.csv",
            f"reason: &p {absolute}\nmatrix: *p",
            1,
        ),
        encoding="utf-8",
    )
    draft = open_draft(config, stamp="2026-12-05T130000Z")
    copied = (draft / "controller.yaml").read_text(encoding="utf-8")
    assert f"reason: &p {absolute}\n" in copied
    assert "matrix: matrix.csv\n" in copied
    assert "*p" not in copied.split("matrix:", 1)[1]
    assert commit_draft(config) == draft

    published = draft / "controller.yaml"
    own = str((draft / "matrix.csv").resolve())
    _thaw(published)
    published.write_text(
        published.read_text(encoding="utf-8").replace(
            "matrix: matrix.csv",
            f"matrix: &kept {own}",
            1,
        ),
        encoding="utf-8",
    )
    second = open_draft(config, stamp="2026-12-05T140000Z")
    anchored = (second / "controller.yaml").read_text(encoding="utf-8")
    assert "matrix: &kept matrix.csv\n" in anchored
    assert own not in anchored
    assert commit_draft(config) == second


def test_open_draft_removes_a_stamp_it_cannot_copy(tmp_path: Path) -> None:
    from tckestrel.desired import open_draft, seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    seeded = seed_latest(config, stamp="2026-12-05T120000Z")
    assert seeded is not None
    controller = seeded / "controller.yaml"
    _thaw(controller)
    controller.write_text(
        controller.read_text(encoding="utf-8").replace("matrix: matrix.csv\n", "", 1),
        encoding="utf-8",
    )
    with pytest.raises(DesiredError, match="matrix must name matrix.csv"):
        open_draft(config, stamp="2026-12-05T130000Z")
    room = tmp_path / "controlroom"
    assert not (room / "2026-12-05T130000Z").exists()
    assert not (room / "draft").exists()


def test_seed_latest_keeps_a_snapshot_published_while_it_starts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import tckestrel.desired as desired

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    real_adopt = desired._adopt_snapshot

    def publish_during_adopt(snapshot, bootstrap, home=None):
        loaded = real_adopt(snapshot, bootstrap, home=home)
        text = (snapshot / "controller.yaml").read_text(encoding="utf-8")
        text = text.replace("state: running", "state: paused", 1)
        text = text.replace("reason: start", "reason: hold", 1)
        desired._write_snapshot(
            snapshot.parent,
            matrix_text=(snapshot / "matrix.csv").read_text(encoding="utf-8"),
            controller_text=text,
            stamp="2026-12-05T120100Z",
        )
        desired._point_latest(snapshot.parent, "2026-12-05T120100Z")
        return loaded

    monkeypatch.setattr(desired, "_adopt_snapshot", publish_during_adopt)
    assert desired.seed_latest(config, stamp="2026-12-05T120000Z") is None
    room = tmp_path / "controlroom"
    assert room.joinpath("latest").readlink() == Path("2026-12-05T120100Z")
    assert not (room / "2026-12-05T120000Z").exists()
    assert "state: paused" in (room / "2026-12-05T120100Z" / "controller.yaml").read_text(
        encoding="utf-8"
    )


def test_concurrent_seeders_publish_one_snapshot(tmp_path: Path) -> None:
    import threading

    from tckestrel.desired import seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    stamp = "2026-12-05T120000Z"
    barrier = threading.Barrier(2)
    results: list[Path | None] = []
    errors: list[BaseException] = []

    def seed() -> None:
        try:
            barrier.wait()
            results.append(seed_latest(config, stamp=stamp))
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=seed) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert [result for result in results if result is not None] == [
        tmp_path / "controlroom" / stamp
    ]
    assert (tmp_path / "controlroom" / "latest").readlink() == Path(stamp)


def test_seed_latest_rejects_a_stamp_left_without_latest(tmp_path: Path) -> None:
    from tckestrel.desired import seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    stamp = "2026-12-05T120000Z"
    (tmp_path / "controlroom" / stamp).mkdir(parents=True)
    with pytest.raises(DesiredError, match="snapshot exists"):
        seed_latest(config, stamp=stamp)
    assert not (tmp_path / "controlroom" / "latest").exists()


def test_seed_latest_runs_only_when_latest_is_missing(tmp_path: Path) -> None:
    from tckestrel.desired import seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    first = seed_latest(config, stamp="2026-12-05T120000Z")
    assert first == tmp_path / "controlroom" / "2026-12-05T120000Z"
    stamped = (first / "controller.yaml").read_text(encoding="utf-8")
    assert "state: running" in stamped
    assert "reason: start" in stamped
    yaml_path.write_text(
        yaml_path.read_text(encoding="utf-8").replace(
            "campaign_id: home-campaign", "campaign_id: edited"
        ),
        encoding="utf-8",
    )
    assert seed_latest(config, stamp="2026-12-05T130000Z") is None
    latest = tmp_path / "controlroom" / "latest"
    assert latest.readlink() == Path("2026-12-05T120000Z")
    assert "home-campaign" in (first / "controller.yaml").read_text(encoding="utf-8")
    assert not (tmp_path / "controlroom" / "2026-12-05T130000Z").exists()


def test_desired_new_refuses_a_second_draft(tmp_path: Path) -> None:
    from tckestrel.cli import main
    from tckestrel.desired import DesiredError, open_draft, seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    with pytest.raises(DesiredError, match="latest is missing"):
        open_draft(config)
    seed_latest(config, stamp="2026-12-05T120000Z")
    opened = open_draft(config, stamp="2026-12-05T130000Z")
    assert opened == tmp_path / "controlroom" / "2026-12-05T130000Z"
    code = main(["desired", "new"])
    assert code == 2
    room = tmp_path / "controlroom"
    assert room.joinpath("latest").readlink() == Path("2026-12-05T120000Z")
    assert room.joinpath("draft").readlink() == Path("2026-12-05T130000Z")


def _hold_draft_lock(root: str, ready: str, release: str) -> None:
    import time
    from pathlib import Path

    from tckestrel.desired import _draft_lock

    with _draft_lock(Path(root)):
        Path(ready).write_text("1", encoding="utf-8")
        deadline = time.monotonic() + 10
        while not Path(release).exists() and time.monotonic() < deadline:
            time.sleep(0.02)


def _open_draft_when_free(
    controller: str, stamp: str, done: str, contended: str
) -> None:
    import fcntl
    from contextlib import contextmanager
    from pathlib import Path

    import tckestrel.desired as desired
    from tckestrel.config import load_config

    real_lock = desired._draft_lock

    @contextmanager
    def _lock_after_probe(root: Path):
        handle = (root / "draft.lock").open("a", encoding="utf-8")
        try:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                Path(contended).write_text("blocked", encoding="utf-8")
            else:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                Path(contended).write_text("free", encoding="utf-8")
        finally:
            handle.close()
        with real_lock(root):
            yield

    desired._draft_lock = _lock_after_probe
    config = load_config(Path(controller))
    draft = desired.open_draft(config, stamp=stamp)
    (draft / "matrix.csv").write_text(
        "source,T1_US_FNAL\nT2_CH_CERN,0.4\n", encoding="utf-8"
    )
    Path(done).write_text(str(draft), encoding="utf-8")


def test_desired_new_waits_until_the_draft_lock_is_free(tmp_path: Path) -> None:
    import multiprocessing
    import time

    from tckestrel.desired import seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    assert seed_latest(config, stamp="2026-12-05T120000Z") is not None
    root = tmp_path / "controlroom"
    ready = tmp_path / "ready"
    release = tmp_path / "release"
    done = tmp_path / "done"
    contended = tmp_path / "contended"
    ctx = multiprocessing.get_context("fork")
    holder = ctx.Process(
        target=_hold_draft_lock,
        args=(str(root), str(ready), str(release)),
    )
    opener = ctx.Process(
        target=_open_draft_when_free,
        args=(str(yaml_path), "2026-12-05T130000Z", str(done), str(contended)),
    )
    holder.start()
    opener_started = False
    try:
        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert ready.exists()
        opener.start()
        opener_started = True
        while time.monotonic() < deadline:
            if (
                contended.exists()
                and contended.read_text(encoding="utf-8") == "blocked"
            ):
                break
            time.sleep(0.02)
        assert contended.read_text(encoding="utf-8") == "blocked"
        opener.join(0.3)
        assert opener.is_alive()
        assert not done.exists()
        release.write_text("1", encoding="utf-8")
        opener.join(5)
        holder.join(5)
    finally:
        if not release.exists():
            release.write_text("1", encoding="utf-8")
        if opener_started:
            opener.join(5)
        holder.join(5)
    assert opener.exitcode == 0
    text = (root / "2026-12-05T130000Z" / "matrix.csv").read_text(encoding="utf-8")
    assert "0.4" in text


def test_a_freeze_failure_leaves_the_draft_unpublished(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from tckestrel.desired import DesiredError, commit_draft, open_draft, seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    assert seed_latest(config, stamp="2026-12-05T120000Z") is not None
    root = tmp_path / "controlroom"
    open_draft(config, stamp="2026-12-05T130000Z")

    def _deny(snapshot: Path) -> None:
        raise PermissionError(f"chmod: {snapshot}")

    monkeypatch.setattr("tckestrel.desired._freeze_snapshot", _deny)
    with pytest.raises(DesiredError, match="read-only"):
        commit_draft(config)
    assert (root / "draft").readlink() == Path("2026-12-05T130000Z")
    assert (root / "latest").readlink() == Path("2026-12-05T120000Z")
    monkeypatch.undo()
    assert commit_draft(config) == root / "2026-12-05T130000Z"


def test_commit_makes_the_snapshot_read_only(tmp_path: Path) -> None:
    from tckestrel.desired import commit_draft, open_draft, seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    seeded = seed_latest(config, stamp="2026-12-05T120000Z")
    assert seeded is not None
    with pytest.raises(OSError):
        (seeded / "matrix.csv").write_text("source,T1_US_FNAL\nT2_CH_CERN,1\n", encoding="utf-8")
    draft = open_draft(config, stamp="2026-12-05T130000Z")
    (draft / "matrix.csv").write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    assert commit_draft(config) == draft
    with pytest.raises(OSError):
        (draft / "controller.yaml").write_text("campaign_id: nope\n", encoding="utf-8")
    with pytest.raises(OSError):
        (seeded / "controller.yaml").write_text("campaign_id: nope\n", encoding="utf-8")
    again = open_draft(config, stamp="2026-12-05T140000Z")
    (again / "matrix.csv").write_text("source,T1_US_FNAL\nT2_CH_CERN,0.3\n", encoding="utf-8")


def test_desired_commit_keeps_latest_when_the_draft_is_rejected(tmp_path: Path) -> None:
    from tckestrel.cli import main
    from tckestrel.desired import DesiredError, commit_draft, open_draft, seed_latest

    yaml_path = _seed_home(tmp_path)
    config = load_config(yaml_path)
    seed_latest(config, stamp="2026-12-05T120000Z")
    draft = open_draft(config, stamp="2026-12-05T130000Z")
    controller = draft / "controller.yaml"
    raw = yaml.safe_load(controller.read_text(encoding="utf-8"))
    raw["campaign_id"] = "other-campaign"
    controller.write_text(yaml.safe_dump(raw), encoding="utf-8")
    room = tmp_path / "controlroom"
    before = room.joinpath("latest").readlink()
    code = main(["desired", "commit"])
    assert code == 2
    assert room.joinpath("latest").readlink() == before
    assert room.joinpath("draft").readlink() == Path("2026-12-05T130000Z")
    with pytest.raises(DesiredError, match="campaign_id changed"):
        commit_draft(config)
    assert room.joinpath("latest").readlink() == before
    assert room.joinpath("draft").is_symlink()
