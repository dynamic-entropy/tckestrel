"""Dataset rules: Rucio expressions pick a data-tier list per matrix pair."""

from __future__ import annotations

from pathlib import Path

import pytest

from helpers import dump_controller
from tckestrel.config import ConfigError, load_config
from tckestrel.datasets import DatasetError, DatasetRule, resolve_datasets
from tckestrel.rse_expression import ExpressionError, RSESite, match_sites


def _site(
    name: str,
    rse: str | None = None,
    **attributes: str,
) -> RSESite:
    return RSESite(name=name, rse=rse or name, attributes=dict(attributes))


CERN = _site("T2_CH_CERN", tier="2", country="CH", pnn="T2_CH_CERN")
FNAL = _site("T1_US_FNAL", rse="T1_US_FNAL_Disk", tier="1", country="US", pnn="T1_US_FNAL")
KIT = _site("T1_DE_KIT", tier="1", country="DE", pnn="T1_DE_KIT")
SITES = [CERN, FNAL, KIT]


def test_star_matches_every_site_in_the_universe() -> None:
    assert match_sites("*", SITES) == {"T2_CH_CERN", "T1_US_FNAL", "T1_DE_KIT"}


def test_bare_token_matches_site_rse_and_pnn_ignoring_case() -> None:
    assert match_sites("t2_ch_cern", SITES) == {"T2_CH_CERN"}
    assert match_sites("T1_US_FNAL_Disk", SITES) == {"T1_US_FNAL"}
    assert match_sites("T1_DE_KIT", SITES) == {"T1_DE_KIT"}


def test_bare_token_matches_a_boolean_rse_attribute() -> None:
    marked = _site("T2_US_UCSD", rse="T2_US_UCSD_Disk", UCSD_BOOL="1")
    assert match_sites("UCSD_BOOL", [marked]) == {"T2_US_UCSD"}
    named = _site("OTHER", rse="OTHER_Disk", pnn="T2_US_UCSD")
    assert match_sites("t2_us_ucsd", [named]) == {"OTHER"}


def test_attribute_equality_is_case_sensitive() -> None:
    assert match_sites("tier=1", SITES) == {"T1_US_FNAL", "T1_DE_KIT"}
    assert match_sites("country=US", SITES) == {"T1_US_FNAL"}
    assert match_sites("country=us", SITES) == set()


def test_operators_associate_left_to_right() -> None:
    assert match_sites("tier=1|tier=2", SITES) == {
        "T2_CH_CERN",
        "T1_US_FNAL",
        "T1_DE_KIT",
    }
    assert match_sites("tier=1&country=CH", SITES) == set()
    assert match_sites("tier=1\\country=US", SITES) == {"T1_DE_KIT"}
    assert match_sites("(tier=1|tier=2)&country=CH", SITES) == {"T2_CH_CERN"}
    assert match_sites("tier=1|tier=2&country=CH", SITES) == {"T2_CH_CERN"}


def test_numeric_attribute_comparisons_skip_values_that_are_not_numbers() -> None:
    sites = [
        _site("T1_US_FNAL", quota="4000"),
        _site("T1_DE_KIT", quota="1000"),
        _site("T2_CH_CERN", quota="n/a"),
    ]
    assert match_sites("quota>3000", sites) == {"T1_US_FNAL"}
    assert match_sites("quota<2000", sites) == {"T1_DE_KIT"}


def test_expression_syntax_errors_name_the_expression() -> None:
    with pytest.raises(ExpressionError, match="parentheses"):
        match_sites("(tier=1", SITES)
    with pytest.raises(ExpressionError, match="syntax"):
        match_sites("tier==1", SITES)
    with pytest.raises(ExpressionError, match="syntax"):
        match_sites("", SITES)


def test_most_specific_rule_wins_and_a_tie_is_an_error() -> None:
    rules = (
        DatasetRule("*", "*", ("PREMIX",)),
        DatasetRule("*", "T2_CH_CERN", ("AOD",)),
        DatasetRule("T2_CH_CERN", "T1_US_FNAL", ("AODSIM",)),
    )
    cells = [
        ("T2_CH_CERN", "T1_US_FNAL"),
        ("T2_CH_CERN", "T2_CH_CERN"),
        ("T1_US_FNAL", "T1_DE_KIT"),
    ]
    chosen = resolve_datasets(rules, cells, SITES, SITES)
    assert chosen[("T2_CH_CERN", "T1_US_FNAL")] == ("AODSIM",)
    assert chosen[("T2_CH_CERN", "T2_CH_CERN")] == ("AOD",)
    assert chosen[("T1_US_FNAL", "T1_DE_KIT")] == ("PREMIX",)

    tied = (
        DatasetRule("T2_CH_CERN", "*", ("AOD",)),
        DatasetRule("*", "T1_US_FNAL", ("PREMIX",)),
    )
    with pytest.raises(DatasetError, match="T2_CH_CERN,T1_US_FNAL"):
        resolve_datasets(tied, [("T2_CH_CERN", "T1_US_FNAL")], SITES, SITES)


def test_a_rule_that_matches_no_matrix_site_is_an_error() -> None:
    rules = (DatasetRule("T2_US_UCSD", "*", ("PREMIX",)),)
    with pytest.raises(DatasetError, match="src_expression"):
        resolve_datasets(rules, [("T2_CH_CERN", "T1_US_FNAL")], SITES, SITES)


def test_a_pair_with_no_rule_stays_unfiltered() -> None:
    rules = (DatasetRule("T2_CH_CERN", "T1_US_FNAL", ("PREMIX",)),)
    chosen = resolve_datasets(
        rules,
        [("T2_CH_CERN", "T1_US_FNAL"), ("T1_US_FNAL", "T1_DE_KIT")],
        SITES,
        SITES,
    )
    assert chosen[("T2_CH_CERN", "T1_US_FNAL")] == ("PREMIX",)
    assert chosen[("T1_US_FNAL", "T1_DE_KIT")] == ()


def test_prepare_datasets_load_from_the_controller(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=fixtures_dir / "matrix.csv",
        prepare={
            "datasets": [
                {
                    "src_expression": "*",
                    "dest_expression": "tier=1",
                    "types": "AOD, AODSIM",
                },
                {
                    "src_expression": "T2_CH_CERN",
                    "dest_expression": "*",
                    "types": ["PREMIX"],
                },
            ]
        },
    )
    config = load_config(yaml_path)
    assert config.prepare.datasets == (
        DatasetRule("*", "tier=1", ("AOD", "AODSIM")),
        DatasetRule("T2_CH_CERN", "*", ("PREMIX",)),
    )


def test_prepare_datasets_reject_a_bad_expression(tmp_path: Path, fixtures_dir: Path) -> None:
    yaml_path = dump_controller(
        tmp_path / "bad.yaml",
        matrix=fixtures_dir / "matrix.csv",
        prepare={
            "datasets": [
                {"src_expression": "(tier", "dest_expression": "*", "types": "AOD"}
            ]
        },
    )
    with pytest.raises(ConfigError, match="src_expression"):
        load_config(yaml_path)


def test_missing_prepare_section_has_no_rules(fixtures_dir: Path) -> None:
    config = load_config(fixtures_dir / "controller.yaml")
    assert config.prepare.datasets == ()
