import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PREFIX = "avg_over_time( ("
SUFFIX = ")[$__interval:30s] )"
SUM_PREFIX = "sum_over_time( ("
SUM_SUFFIX = (
    ")[$__interval:30s] ) / scalar(count_over_time(vector(1)[$__interval:30s]))"
)
# Absent series count as zero so the CMS-site stack equals the per-link total.
ZERO_FILL = {
    "Achieved throughput": {"A"},
    "Achieved rate by CMS site": {"A"},
}

BIN_OPTIONS = [
    {"selected": True, "text": "auto", "value": "1m"},
    {"selected": False, "text": "1m", "value": "1m"},
    {"selected": False, "text": "5m", "value": "5m"},
    {"selected": False, "text": "15m", "value": "15m"},
]


def dashboard_paths() -> list[Path]:
    paths = [ROOT / "dashboards" / "tckestrel-dc27.json"]
    sibling = ROOT.parent / "xrdhover" / "dashboards"
    for name in ("xrdhover-dc27.json", "xrdhover-dc27-per-job.json"):
        path = sibling / name
        if path.is_file():
            paths.append(path)
    return paths


def walk(panels: list) -> list:
    found = []
    for panel in panels or []:
        if panel.get("type") == "row":
            found.extend(walk(panel.get("panels")))
            continue
        found.append(panel)
    return found


def test_dashboard_binning() -> None:
    paths = dashboard_paths()
    assert paths[0].name == "tckestrel-dc27.json"
    for path in paths:
        data = json.loads(path.read_text(encoding="utf-8"))
        variables = data["templating"]["list"]
        bin_var = next(item for item in variables if item["name"] == "bin")
        assert bin_var["label"] == "Bin"
        assert bin_var["type"] == "custom"
        assert bin_var["query"] == "auto : 1m,1m,5m,15m"
        assert bin_var["current"] == {
            "selected": True,
            "text": "auto",
            "value": "1m",
        }
        assert bin_var["options"] == BIN_OPTIONS
        xrdhover = "xrdhover" in path.name
        for panel in walk(data["panels"]):
            kind = panel["type"]
            exprs = [target["expr"] for target in panel.get("targets") or []]
            if kind == "timeseries":
                assert panel["interval"] == "$bin"
                custom = panel["fieldConfig"]["defaults"]["custom"]
                assert custom["lineInterpolation"] == "stepBefore"
                assert custom["spanNulls"] is False
                assert exprs
                for target in panel.get("targets") or []:
                    expr = target["expr"]
                    zero = target.get("refId") in ZERO_FILL.get(panel.get("title"), set())
                    if zero:
                        assert expr.startswith(SUM_PREFIX) and expr.endswith(SUM_SUFFIX)
                        inner = expr[len(SUM_PREFIX) : -len(SUM_SUFFIX)]
                    else:
                        assert expr.startswith(PREFIX) and expr.endswith(SUFFIX)
                        inner = expr[len(PREFIX) : -len(SUFFIX)]
                    assert "avg_over_time" not in inner
                    assert "sum_over_time" not in inner
                    if xrdhover:
                        assert "xrdhover_" in inner and "[2m]" in inner
                    else:
                        assert "tckestrel_" in inner and "[2m]" not in inner
            elif kind in ("stat", "table"):
                assert "interval" not in panel
                for expr in exprs:
                    assert "avg_over_time" not in expr
                    assert "$__interval" not in expr
