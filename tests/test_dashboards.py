import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PREFIX = "avg_over_time( ("
SUFFIX = ")[$__interval:30s] )"
SUM_PREFIX = "sum_over_time( ("
# vector(1) is one sample short of a real subquery on this Prometheus, so
# dividing by it draws the stack at 3/2 of avg_over_time. The divisor is the
# sample count of the zero-filled total, which is what Achieved and Target average.
SUM_SPLIT = ")[$__interval:30s] ) / scalar(count_over_time( ("
SUM_TAIL = ") or vector(0))[$__interval:30s] ))"
# Absent series count as zero so the per-link stack equals the Achieved line.
ZERO_FILL = {
    "Achieved throughput": {"A"},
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


def _assert_snapshot_clock(expr: str) -> None:
    """Newest snapshot is the unfiltered file clock, not one series' own past."""
    if "tckestrel_loop_" in expr:
        clock = "tckestrel_loop_submits_per_minute"
    else:
        clock = "tckestrel_jobs"
    assert (
        f'{clock}{{job=~"$job", campaign_id=~"$campaign_id"}}[$__range]' in expr
    )


def peel_absent_zero(expr: str) -> str:
    """Drop the trailing `or (…[$__range]… * 0)` that draws a missing series as 0."""
    token = " or ("
    cut = expr.rfind(token)
    if cut < 0:
        return expr
    rest = expr[cut:]
    if "[$__range]" in rest and rest.endswith("* 0)"):
        return expr[:cut]
    return expr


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
        if path.name == "xrdhover-dc27.json":
            assert data["refresh"] == "30s"
            titles = [panel.get("title") for panel in walk(data["panels"])]
            for gone in (
                "Achieved rate by CMS site",
                "FileSessions rate by CMS site",
                "In-flight vs max_inflight",
            ):
                assert gone not in titles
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
                    overlay = "label_replace(vector(0)" in expr
                    if overlay:
                        assert "[$__range]" not in expr
                    elif not xrdhover:
                        assert "[$__range]" in expr and "last_over_time(" in expr
                        assert "* 0" not in expr
                    else:
                        assert "[$__range]" in expr and "* 0" in expr
                        expr = peel_absent_zero(expr)
                    zero = target.get("refId") in ZERO_FILL.get(panel.get("title"), set())
                    per_job = "per-job" in path.name
                    if per_job:
                        assert not expr.startswith(PREFIX)
                        assert "$__interval" not in expr
                        inner = expr
                    elif zero:
                        assert "count_over_time(vector(1)" not in expr
                        assert expr.startswith(SUM_PREFIX)
                        head, tail = expr.split(SUM_SPLIT, 1)
                        inner = head[len(SUM_PREFIX) :]
                        assert tail.endswith(SUM_TAIL)
                        ungrouped = tail[: -len(SUM_TAIL)]
                        assert ungrouped == "(" + re.sub(
                            r"sum by \([^)]*\)", "sum", inner, count=1
                        )
                    else:
                        assert expr.startswith(PREFIX) and expr.endswith(SUFFIX)
                        inner = expr[len(PREFIX) : -len(SUFFIX)]
                    assert "avg_over_time" not in inner
                    assert "sum_over_time" not in inner
                    if xrdhover:
                        assert "xrdhover_" in inner and "[2m]" in inner
                        assert "tckestrel_job_running" not in inner
                        assert "[3h]" not in inner
                        assert "< 120" in inner
                        assert "xrdhover_site_" not in inner
                        if "label_replace(vector(0)" in target["expr"]:
                            assert "[$__range]" not in target["expr"]
                    else:
                        assert "tckestrel_" in inner and "[2m]" not in inner
                        assert "node_textfile_mtime_seconds" not in inner
                        assert "$__from" in inner and "== on() group_left()" in inner
                        _assert_snapshot_clock(inner)
            elif kind in ("stat", "table"):
                assert "interval" not in panel
                for expr in exprs:
                    assert "avg_over_time" not in expr
                    assert "$__interval" not in expr
                    if xrdhover:
                        assert "tckestrel_job_running" not in expr
                        assert "[3h]" not in expr
                        assert "< 120" in expr
                    elif kind == "stat":
                        assert panel["options"]["reduceOptions"]["calcs"] == ["last"]
                        assert "or vector(0)" in expr
                        assert "last_over_time(" in expr and "[$__range]" in expr
                        assert "* 0" not in expr
                        assert "node_textfile_mtime_seconds" not in expr
                        assert "$__from" in expr and "== on() group_left()" in expr
                        _assert_snapshot_clock(expr)
                    elif not xrdhover:
                        assert "last_over_time(" in expr and "[$__range]" in expr
                        assert "* 0" not in expr and "$__from" in expr
                        _assert_snapshot_clock(expr)
