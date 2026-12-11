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
                        assert "tckestrel_job_running" in inner
                        assert "[3h]" in inner
                        assert "< 120" in inner
                        assert (
                            'and on (job, job_id) (last_over_time(tckestrel_job_running'
                            '{job=~"$job", source=~"$source", dest=~"$dest"}[2m]) == 1)'
                        ) in inner
                        if "rate(" in inner:
                            assert "[3h:30s]" in inner
                            assert "< 60" in inner
                            assert "< 120)[3h:30s]" not in inner
                            assert "< 120))[3h:30s]" not in inner
                            assert "< 120)))[3h:30s]" not in inner
                        if "xrdhover_site_" in inner:
                            # Each series keeps its own sample timestamp. A site
                            # scraped earlier than the newest push drops out. A site
                            # scraped with that push stays, including after the
                            # whole snapshot goes stale.
                            assert "timestamp(last_over_time(" not in inner
                            assert any(
                                (
                                    "max_over_time(timestamp("
                                    f"{metric}"
                                    '{job=~"$job", source=~"$source", dest=~"$dest"})[3h:30s])'
                                )
                                in inner
                                for metric in (
                                    "xrdhover_site_achieved_rate_bytes",
                                    "xrdhover_site_sessions_total",
                                )
                            )
                            assert (
                                "== on (job, src_dst, job_id, host) group_left "
                                "max by (job, src_dst, job_id, host) (max_over_time(timestamp("
                                'xrdhover_push_time_seconds{job=~"$job", source=~"$source", '
                                'dest=~"$dest"})[3h:30s])))'
                            ) in inner
                        if "per-job" in path.name and "[3h]" in inner:
                            assert (
                                'max by (job, src_dst, job_id) (last_over_time('
                                'xrdhover_push_time_seconds{job=~"$job", source=~"$source", '
                                'dest=~"$dest", job_id=~"$job_id"}[3h]))'
                            ) in inner
                            assert (
                                'max by (job, src_dst, job_id) (last_over_time('
                                'xrdhover_push_time_seconds{job=~"$job", source=~"$source", '
                                'dest=~"$dest", host=~"$host"'
                            ) not in inner
                    else:
                        assert "tckestrel_" in inner and "[2m]" not in inner
            elif kind in ("stat", "table"):
                assert "interval" not in panel
                for expr in exprs:
                    assert "avg_over_time" not in expr
                    assert "$__interval" not in expr
                    if xrdhover:
                        assert "tckestrel_job_running" not in expr
                        assert "[3h]" not in expr
                        assert "< 120" in expr
