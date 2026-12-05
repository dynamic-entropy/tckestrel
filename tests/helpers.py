"""Write nested controller YAML for tests."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import yaml

from tckestrel.home import ENV, forget_home


def set_x509_proxy(tmp_path: Path, monkeypatch: object) -> Path:
    """Point ``X509_USER_PROXY`` at a dummy file (xrdhover storage proxy)."""
    path = tmp_path / "x509up"
    path.write_text("proxy", encoding="utf-8")
    monkeypatch.setenv("X509_USER_PROXY", str(path))
    return path


_PLAN_KEEP = frozenset({"target_rate_gbps", "read_size_bytes", "max_session_bytes"})
_LOOP_KEEP = frozenset(
    {
        "submits_per_minute",
        "min_job_lifetime_s",
        "ramp_jobs_per_tick",
    }
)


def _plan_body(plan: dict | None) -> dict:
    """Keep the new plan keys. Map the old rate knob onto ``target_rate_gbps``."""
    src = dict(plan or {})
    body = {key: src[key] for key in _PLAN_KEEP if key in src}
    if "target_rate_gbps" not in body:
        if src.get("uncapped"):
            body["target_rate_gbps"] = 0
        elif "max_job_rate_gbps" in src:
            body["target_rate_gbps"] = src["max_job_rate_gbps"]
    if "max_session_bytes" not in body and src.get("max_bytes_per_session") not in (
        None,
        0,
    ):
        body["max_session_bytes"] = src["max_bytes_per_session"]
    return body


def _loop_body(loop: dict | None) -> dict | None:
    if not loop:
        return None
    body = {key: loop[key] for key in _LOOP_KEEP if key in loop}
    return body or None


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
    prepare: dict | None = None,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    forget_home()
    os.environ[ENV] = str(path.parent.resolve())
    matrix_path = Path(matrix)
    dest_matrix = path.parent / "matrix.csv"
    if matrix_path.resolve() != dest_matrix.resolve():
        shutil.copyfile(matrix_path, dest_matrix)
    del filelists_dir
    body: dict = {
        "campaign_id": campaign_id,
        "matrix": "matrix.csv",
        "plan": _plan_body(plan),
        "submit": {
            "prom_path": "/home/grid/rchauhan/prom/",
            **(submit or {}),
        },
    }
    if site_map is not None:
        body["site_map"] = str(site_map)
    if payload:
        body["payload"] = payload
    if auth:
        body["auth"] = auth
    if prepare:
        body["prepare"] = prepare
    kept_loop = _loop_body(loop)
    if kept_loop:
        body["loop"] = kept_loop
    path.write_text(yaml.safe_dump(body), encoding="utf-8")
    return path


def snapshot_controller(
    bootstrap: Path,
    *,
    state: str,
    reason: str,
    matrix: str = "matrix.csv",
    plan: dict | None = None,
) -> str:
    """Controller text for a snapshot. Identity keys stay equal to ``bootstrap``."""
    raw = yaml.safe_load(bootstrap.read_text(encoding="utf-8"))
    raw["matrix"] = matrix
    raw["state"] = state
    raw["reason"] = reason
    if plan is not None:
        raw["plan"] = plan
    return yaml.safe_dump(raw)


def write_link_campaign(
    tmp_path: Path,
    *,
    n_files: int = 4,
    file_bytes: int = 100_000_000_000,
    source: str = "T2_CH_CERN",
    dest: str = "T1_US_FNAL",
    rate_gbps: float = 2.0,
    rse: str = "T2_CH_CERN_Disk",
    shortfall: bool = False,
) -> Path:
    """One prepare directory: ``links.csv`` and a single-file sidecar."""
    campaign = tmp_path / "prepare"
    campaign.mkdir(parents=True, exist_ok=True)
    rel = f"{source}__{dest}.csv"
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
