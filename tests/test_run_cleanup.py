"""What the hourly cleanup deletes under run/."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from tckestrel import run_cleanup
from tckestrel.run_cleanup import KEEP_S, clean_run_dir
from tckestrel.scheduler import JobRecord

NOW = 1_800_000_000.0


def _job(iwd: Path | None) -> JobRecord:
    return JobRecord(
        id="1.0",
        status="Removed",
        dest="D",
        source="S",
        campaign_id="camp",
        run_id="S__D",
        job_id="S__D__camp__0",
        iwd=None if iwd is None else str(iwd),
    )


def _directory(home: Path, name: str, age: float, log_age: float | None = None) -> Path:
    path = home / "run" / "jobs" / "S__D" / "0" / name
    (path / "logs").mkdir(parents=True)
    os.utime(path / "logs", (NOW - (log_age or age),) * 2)
    os.utime(path, (NOW - age,) * 2)
    return path


def test_only_old_unused_submit_directories_go(tmp_path: Path) -> None:
    old = _directory(tmp_path, "1", KEEP_S + 1)
    queued = _directory(tmp_path, "2", KEEP_S + 1)
    young = _directory(tmp_path, "3", KEEP_S - 1)
    logged = _directory(tmp_path, "4", KEEP_S + 1, log_age=60)
    # run --test submits from the index directory, next to the numbered ones.
    test_logs = _directory(tmp_path, "logs", KEEP_S + 1)
    assert clean_run_dir(tmp_path, [_job(queued)], NOW) == 1
    assert not old.exists()
    assert all(path.is_dir() for path in (queued, young, logged, test_logs))


def test_a_job_without_a_directory_stops_the_cleanup(tmp_path: Path) -> None:
    old = _directory(tmp_path, "1", KEEP_S + 1)
    assert clean_run_dir(tmp_path, [_job(None)], NOW) == 0
    assert old.is_dir()


def test_a_large_event_log_is_moved_aside(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run_cleanup, "EVENT_LOG_BYTES", 3)
    log = tmp_path / "run" / "condor.log"
    log.parent.mkdir()
    log.write_text("abc")
    clean_run_dir(tmp_path, [], NOW)
    assert log.exists()
    log.write_text("abcd")
    clean_run_dir(tmp_path, [], NOW)
    assert not log.exists()
    assert (log.parent / "condor.log.1").read_text() == "abcd"
