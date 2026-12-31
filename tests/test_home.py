"""TCKESTREL_HOME is read once. -c names the controller file."""

from __future__ import annotations

from pathlib import Path

import pytest

from helpers import dump_controller
from tckestrel.cli import main
from tckestrel.desired import open_campaign
from tckestrel.home import HomeError, forget_home, remember_home


def test_unset_home_is_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TCKESTREL_HOME", raising=False)
    forget_home()
    monkeypatch.chdir(tmp_path)
    assert remember_home() == tmp_path.resolve()


def test_empty_home_uses_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TCKESTREL_HOME", "  ")
    forget_home()
    monkeypatch.chdir(tmp_path)
    assert remember_home() == tmp_path.resolve()


def test_later_home_change_is_ignored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    other = tmp_path / "other"
    other.mkdir()
    monkeypatch.setenv("TCKESTREL_HOME", str(tmp_path))
    forget_home()
    first = remember_home()
    monkeypatch.setenv("TCKESTREL_HOME", str(other))
    assert remember_home() == first
    assert first == tmp_path.resolve()


def test_home_must_already_be_a_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    missing = tmp_path / "missing"
    monkeypatch.setenv("TCKESTREL_HOME", str(missing))
    forget_home()
    with pytest.raises(HomeError, match="not a directory"):
        remember_home()
    assert not missing.exists()


def test_omitted_config_is_controller_yaml(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    matrix = tmp_path / "rates.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        campaign_id="from-home",
        plan={"target_rate_gbps": 0.1},
    )
    code = main(["run", "--dry-run"])
    captured = capsys.readouterr()
    assert code == 0
    assert "T2_CH_CERN" in captured.out
    assert "T1_US_FNAL" in captured.out


def test_relative_config_is_read_from_the_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "campaign"
    home.mkdir()
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    matrix = home / "rates.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    dump_controller(
        home / "seed.yaml",
        matrix=matrix,
        campaign_id="from-home",
        plan={"target_rate_gbps": 0.1},
    )
    (checkout / "seed.yaml").write_text("campaign_id: [\n", encoding="utf-8")
    monkeypatch.chdir(checkout)
    code = main(["run", "--dry-run", "-c", "seed.yaml"])
    captured = capsys.readouterr()
    assert code == 0
    assert "T2_CH_CERN" in captured.out
    assert "from-home" not in captured.err


def test_config_flag_names_the_controller_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    matrix = tmp_path / "rates.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    seed = dump_controller(
        tmp_path / "seed.yaml",
        matrix=matrix,
        campaign_id="from-seed",
        plan={"target_rate_gbps": 0.1},
    )
    code = main(["run", "--dry-run", "-c", str(seed)])
    assert code == 0
    assert "T2_CH_CERN" in capsys.readouterr().out
    loaded = open_campaign(str(seed))
    assert loaded.source_path == seed.resolve()
    assert loaded.home == tmp_path.resolve()
    assert loaded.matrix == (tmp_path / "matrix.csv").resolve()
