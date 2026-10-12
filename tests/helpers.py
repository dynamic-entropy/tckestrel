"""Write nested controller YAML for tests."""

from __future__ import annotations

from pathlib import Path

import yaml


def set_x509_proxy(tmp_path: Path, monkeypatch: object) -> Path:
    """Point ``X509_USER_PROXY`` at a dummy file (xrdhover storage proxy)."""
    path = tmp_path / "x509up"
    path.write_text("proxy", encoding="utf-8")
    monkeypatch.setenv("X509_USER_PROXY", str(path))
    return path


def _plan_body(plan: dict | None) -> dict:
    body = {"min_jobs_per_cell": 1, **(plan or {})}
    if not body.get("uncapped"):
        body.setdefault("max_job_rate_gbps", 0.1)
    return body


def dump_controller(
    path: Path,
    *,
    matrix: Path | str,
    campaign_id: str = "x",
    filelists_dir: Path | str | None = None,
    site_map: Path | str | None = None,
    plan: dict | None = None,
    payload: dict | None = None,
    submit: dict | None = None,
    auth: dict | None = None,
    loop: dict | None = None,
) -> Path:
    body: dict = {
        "campaign_id": campaign_id,
        "matrix": str(matrix),
        "plan": _plan_body(plan),
        "submit": {
            "pushgateway_url": "http://127.0.0.1:9091",
            **(submit or {}),
        },
    }
    if filelists_dir is not None:
        body["filelists_dir"] = str(filelists_dir)
    if site_map is not None:
        body["site_map"] = str(site_map)
    if payload:
        body["payload"] = payload
    if auth:
        body["auth"] = auth
    if loop:
        body["loop"] = loop
    path.write_text(yaml.safe_dump(body), encoding="utf-8")
    return path


def write_link_campaign(
    tmp_path: Path,
    *,
    n_files: int = 4,
    file_bytes: int = 1_000_000_000,
    source: str = "T2_CH_CERN",
    dest: str = "T1_US_FNAL",
    rate_gbps: float = 2.0,
    rse: str = "T2_CH_CERN_Disk",
    shortfall: bool = False,
) -> Path:
    """Spark-shaped campaign dir with one cell and ``n_files`` LFNs."""
    campaign = tmp_path / "campaign"
    filelists = campaign / "filelists"
    filelists.mkdir(parents=True)
    rel = f"filelists/{source}__{dest}.csv"
    rows = ["lfn,bytes,rse"]
    selected = 0
    for index in range(n_files):
        rows.append(f"/store/mc/PREMIX/f{index}.root,{file_bytes},{rse}")
        selected += file_bytes
    (campaign / rel).write_text("\n".join(rows) + "\n", encoding="utf-8")
    flag = "true" if shortfall else "false"
    (campaign / "links.csv").write_text(
        "source,dest,rate_gbps,rse,file_list,n_files,selected_bytes,target_bytes,shortfall\n"
        f"{source},{dest},{rate_gbps},{rse},{rel},{n_files},{selected},{selected},{flag}\n",
        encoding="utf-8",
    )
    return campaign
