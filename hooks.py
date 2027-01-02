"""MkDocs hook. Replaces [[diagram name]], [[timescales]] and [[transcript]]."""

import json
import re
from html import escape
from math import log10
from pathlib import Path

ROOT = Path(__file__).parent

CAPTIONS = {
    "architecture": "Blue marks TCKestrel and orange marks XrdHover. The thick line carries the file data. The submit host never touches it.",
    "breaker": "Each link has its own state. The rest of the campaign keeps running while one link is stopped.",
}

# Label, seconds, owner. Checked against the sources linked on the page.
TIMES = [
    ("One 16 MiB read at 100 Mbps", 1.342, "b", "1.3 s"),
    ("Longest stall the bucket can make up", 20, "b", "20 s"),
    ("Metrics snapshot", 30, "b", "30 s"),
    ("Pause between controller passes", 60, "a", "60 s"),
    ("Longest wait between failed sessions", 60, "b", "60 s"),
    ("Dashboards ignore older metrics", 120, "a", "2 min"),
    ("Job gives up when it reads nothing", 600, "b", "10 min"),
    ("Failed slot or stopped link waits", 900, "a", "15 min"),
    ("File lists are refreshed", 3600, "a", "1 h"),
    ("Shortest job in the example plan", 8000, "b", "2 h 13 min"),
]


def timescales():
    x = lambda s: 330 + 400 * log10(s) / 4
    height = 44 + 27 * len(TIMES)
    out = [f'<svg viewBox="0 0 860 {height}" role="img" aria-label="'
           + escape("; ".join(f"{label}: {text}" for label, _, _, text in TIMES)) + '">']
    for s, text in ((1, "1 s"), (10, "10 s"), (100, "100 s"), (1000, "17 min"), (10000, "2.8 h")):
        out.append(f'<line class="gridline" x1="{x(s)}" x2="{x(s)}" y1="28" y2="{height - 8}"/>'
                   f'<text class="small" x="{x(s)}" y="19" text-anchor="middle">{text}</text>')
    for row, (label, s, owner, text) in enumerate(TIMES):
        y = 46 + 27 * row
        out.append(f'<text x="312" y="{y + 4}" text-anchor="end">{label}</text>'
                   f'<circle class="{owner}" cx="{x(s):.1f}" cy="{y}" r="6"/>'
                   f'<text x="{x(s) + 13:.1f}" y="{y + 4}">{text}</text>')
    return figure("".join(out) + "</svg>",
                  "Log scale. Orange happens inside a job and blue across the fleet. Fast reactions stay local. Slower ones can look at the whole link.")


def figure(svg, caption):
    return f'<figure class="diagram"><div tabindex="0" role="group" aria-label="Diagram">{svg}</div><figcaption>{caption}</figcaption></figure>'


def transcript():
    out = []
    for s in json.loads((ROOT / "docs/data/scenarios.json").read_text(encoding="utf-8")):
        out.append(f"<h4>{escape(s['name'])}</h4><ol>")
        for f in s["frames"]:
            did = []
            if f["submit"]:
                did.append("submitted slots " + ", ".join(map(str, f["submit"])))
            if f["remove"]:
                did.append("removed slots " + ", ".join(map(str, f["remove"])))
            out.append(f"<li><strong>{escape(f['title'])}.</strong> {escape(f['text'])} "
                       f"<em>Decision: {escape(f['reason'])}; {' and '.join(did) or 'no change'}.</em></li>")
        out.append(f"</ol><p>{escape(s['lesson'])}</p>")
    return "<details><summary>Read every scenario as text</summary>" + "".join(out) + "</details>"


def on_page_markdown(markdown, **_):
    def put(match):
        kind, _, name = match.group(1).partition(" ")
        if kind == "diagram":
            svg = (ROOT / "diagrams" / f"{name}.svg").read_text(encoding="utf-8")
            return figure(svg.replace("\n", ""), CAPTIONS[name])
        return {"timescales": timescales, "transcript": transcript}[kind]()
    return re.sub(r"^\[\[(.+?)\]\]$", put, markdown, flags=re.M)
