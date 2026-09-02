from pathlib import Path

from tckestrel.chirp_cleanup import cleanup_prom_files, list_prom_files


def test_list_prom_files_finds_xrdhover_proms(tmp_path: Path) -> None:
    (tmp_path / "xrdhover_CERN__FNAL_job0.prom").write_text("# prom\n")
    (tmp_path / "xrdhover_CERN__KIT_job1.prom").write_text("# prom\n")
    (tmp_path / "other.prom").write_text("# unrelated\n")
    (tmp_path / "not_prom.txt").write_text("text\n")
    found = list_prom_files(tmp_path)
    assert len(found) == 2
    assert all(p.name.startswith("xrdhover_") for p in found)


def test_cleanup_removes_stale_files(tmp_path: Path) -> None:
    live = tmp_path / "xrdhover_CERN__FNAL_job0.prom"
    stale = tmp_path / "xrdhover_CERN__KIT_job1.prom"
    live.write_text("# live\n")
    stale.write_text("# stale\n")
    deleted = cleanup_prom_files(tmp_path, {"CERN__FNAL_job0"})
    assert deleted == [stale]
    assert live.exists()
    assert not stale.exists()


def test_cleanup_noop_when_all_live(tmp_path: Path) -> None:
    f1 = tmp_path / "xrdhover_a.prom"
    f2 = tmp_path / "xrdhover_b.prom"
    f1.write_text("# a\n")
    f2.write_text("# b\n")
    deleted = cleanup_prom_files(tmp_path, {"a", "b"})
    assert deleted == []
    assert f1.exists() and f2.exists()


def test_cleanup_handles_missing_directory() -> None:
    deleted = cleanup_prom_files("/nonexistent/path", set())
    assert deleted == []
