"""Which .prom files a campaign may delete."""

from pathlib import Path

from tckestrel.chirp_cleanup import cleanup_prom_files, list_prom_files

LINK = "CERN__FNAL"


def _write(directory: Path, *names: str) -> None:
    for name in names:
        (directory / name).write_text("# prom\n", encoding="utf-8")


def _left(directory: Path) -> list[str]:
    return sorted(path.name for path in directory.iterdir())


def test_list_prom_files_finds_xrdhover_proms(tmp_path: Path) -> None:
    _write(tmp_path, "xrdhover_a.prom", "other.prom", "xrdhover_a.txt")
    assert [path.name for path in list_prom_files(tmp_path)] == ["xrdhover_a.prom"]


def test_only_this_campaigns_finished_jobs_are_deleted(tmp_path: Path) -> None:
    kept = [
        f"xrdhover_{LINK}__camp__0.prom",
        f"xrdhover_{LINK}__other__1.prom",
        f"xrdhover_{LINK}__camp__x.prom",
    ]
    gone = ["xrdhover_CERN__KIT__camp__1.prom", f"xrdhover_{LINK}__camp__1.prom"]
    _write(tmp_path, *kept, *gone)
    deleted = cleanup_prom_files(tmp_path, {f"{LINK}__camp__0"}, "camp")
    assert [path.name for path in deleted] == sorted(gone)
    assert _left(tmp_path) == sorted(kept)


def test_a_missing_directory_is_empty(tmp_path: Path) -> None:
    assert cleanup_prom_files(tmp_path / "none", set(), "camp") == []
