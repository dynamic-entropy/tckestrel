"""Run after `mkdocs build --strict`. Checks links, page text and the interactive hooks."""

import json
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit
from xml.etree import ElementTree

from bs4 import BeautifulSoup

ROOT = Path("site")
pages = {p.name: BeautifulSoup(p.read_text(encoding="utf-8"), "html.parser") for p in ROOT.glob("*.html")}
assert {p.stem + ".html" for p in Path("docs").glob("*.md")} == pages.keys() - {"404.html"}

for name, page in pages.items():
    ids = [tag["id"] for tag in page.select("[id]")]
    assert len(ids) == len(set(ids)), f"{name}: repeated id"
    text = page.get_text()
    assert "[[" not in page.find("article").get_text() if page.find("article") else True, f"{name}: unfilled placeholder"
    assert "{{" not in text, f"{name}: unfilled placeholder"
    for tag in page.select("[href], [src]"):
        link = urlsplit(tag.get("href") or tag.get("src"))
        if link.scheme or link.netloc:
            continue
        path = unquote(link.path.removeprefix("/tckestrel/")) or name
        path = "index.html" if path in (".", "./") else path
        assert (ROOT / path).is_file(), f"{name}: no {path}"
        if link.fragment and path in pages:
            assert pages[path].find(id=unquote(link.fragment)), f"{name}: no {path}#{link.fragment}"

for path in ROOT.glob("assets/*.svg"):
    ElementTree.parse(path)
live = {tag["data-live"] for page in pages.values() for tag in page.select("[data-live]")}
assert live == {"matrix", "bucket", "faults"}, live
scenarios = json.loads((ROOT / "data/scenarios.json").read_text(encoding="utf-8"))
shown = pages["failures.html"].get_text()
assert all(f["title"] in shown for s in scenarios for f in s["frames"])

# Names that belong to one site's operations, not to a public page.
for word in ("vocms", "rchauhan", "crab3@", "/afs/", "/home/grid"):
    hits = [str(p) for p in ROOT.rglob("*") if p.suffix in {".html", ".json", ".js", ".css"}
            and word in p.read_text(encoding="utf-8")]
    assert not hits, f"{word} in {hits}"

print(f"verified {len(pages)} pages and {len(scenarios)} scenarios", file=sys.stderr)
