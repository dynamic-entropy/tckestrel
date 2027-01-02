"""The published pages: samples load, links resolve, no personal paths."""

import re
from pathlib import Path

import pytest

from tckestrel.cli import main

README = Path("README.md")
CONFIGURATION = Path("docs/configuration.md")
OPERATIONS = Path("docs/operations.md")
PAGES = (
    README,
    CONFIGURATION,
    OPERATIONS,
    Path("docs/condor.md"),
    Path("docs/monitoring.md"),
    Path("dashboards/README.md"),
)


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("TCKESTREL_HOME", str(tmp_path))
    return tmp_path


def _heredoc(name: str) -> str:
    text = README.read_text(encoding="utf-8")
    return re.search(rf"/{re.escape(name)} <<'END'\n(.*?)^END$", text, re.S | re.M)[1]


def test_readme_demo_plans_nine_jobs(home, capsys) -> None:
    for name in ("matrix.csv", "controller.yaml"):
        (home / name).write_text(_heredoc(name), encoding="utf-8")
    assert main(["run", "--dry-run"]) == 0
    rows = [line.split() for line in capsys.readouterr().out.splitlines()]
    assert [row[3] for row in rows if row and row[0] == "T2_CH_CERN"] == ["6", "3"]


def test_configuration_sample_loads(home) -> None:
    text = CONFIGURATION.read_text(encoding="utf-8")
    sample = re.search(r"```yaml\n(campaign_id:.*?)```", text, re.S)[1]
    (home / "controller.yaml").write_text(
        sample.replace("<textfile directory>", str(home)).replace("<login>", "user"),
        encoding="utf-8",
    )
    (home / "matrix.csv").write_text(_heredoc("matrix.csv"), encoding="utf-8")
    assert main(["run", "--dry-run"]) == 0


def test_example_campaign_loads_and_names_no_account(home) -> None:
    for name in ("controller.yaml", "matrix.csv"):
        text = Path("examples", name).read_text(encoding="utf-8")
        for personal in ("rchauhan", "/home/grid", "vocms"):
            assert personal not in text
        (home / name).write_text(text, encoding="utf-8")
    assert main(["run", "--dry-run"]) == 0


@pytest.mark.parametrize("page", PAGES, ids=str)
def test_relative_links_resolve(page) -> None:
    text = re.sub(r"```.*?```", "", page.read_text(encoding="utf-8"), flags=re.S)
    links = re.findall(r"\]\(([^)\s]+)\)", text)
    links += re.findall(r'(?:src|srcset)="([^"]+)"', text)
    for link in links:
        if link.startswith(("http://", "https://")):
            continue
        name, _, anchor = link.partition("#")
        target = page.parent / name if name else page
        assert target.exists(), link
        if anchor:
            headings = re.findall(r"^#+ (.+)$", target.read_text(encoding="utf-8"), re.M)
            slugs = {
                re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")
                for heading in headings
            }
            assert anchor in slugs, link


def test_install_pages_name_no_account() -> None:
    for page in (README, OPERATIONS):
        text = page.read_text(encoding="utf-8")
        for personal in ("rchauhan", "/home/grid", "vocms"):
            assert personal not in text


def test_operations_covers_running_and_stopping() -> None:
    text = OPERATIONS.read_text(encoding="utf-8")
    for needed in (
        "uv sync --no-dev --python 3.12",
        "tckestrel run --test",
        "a second `tckestrel run` exits 2",
        "Its jobs stay in the queue",
        "chmod 600",
    ):
        assert needed in text
    for token in re.findall(
        r"__TCKESTREL_\w+?__", Path("deploy/tckestrel.service").read_text(encoding="utf-8")
    ):
        assert token in text
