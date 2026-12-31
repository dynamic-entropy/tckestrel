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


_PLAN_KEEP = frozenset(
    {
        "target_rate_gbps",
        "read_size_bytes",
        "max_session_bytes",
        "rate_sets",
        "duration_s",
    }
)


def _plan_body(plan: dict | None) -> dict:
    src = dict(plan or {})
    body = {key: src[key] for key in _PLAN_KEEP if key in src}
    # The loader has no default. Tests that omit the key still describe a
    # campaign whose base wall is the historical 8000 s.
    body.setdefault("duration_s", 8000)
    return body


def dump_controller(
    path: Path,
    *,
    matrix: Path | str,
    campaign_id: str = "x",
    site_map: Path | str | None = None,
    plan: dict | None = None,
    payload: dict | None = None,
    submit: dict | None = None,
    auth: dict | None = None,
    prepare: dict | None = None,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    forget_home()
    os.environ[ENV] = str(path.parent.resolve())
    matrix_path = Path(matrix)
    dest_matrix = path.parent / "matrix.csv"
    if matrix_path.resolve() != dest_matrix.resolve():
        shutil.copyfile(matrix_path, dest_matrix)
    body: dict = {
        "campaign_id": campaign_id,
        "matrix": "matrix.csv",
        "plan": _plan_body(plan),
        "submit": {
            "prom_path": str(path.parent / "prom"),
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
        merged = dict(plan)
        current = raw.get("plan") if isinstance(raw.get("plan"), dict) else {}
        merged.setdefault("duration_s", current.get("duration_s", 8000))
        raw["plan"] = merged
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
    """One prepare directory: ``links.csv`` and ``job_<index>.csv`` lists."""
    campaign = tmp_path / "prepare"
    campaign.mkdir(parents=True, exist_ok=True)
    rel = f"{source}__{dest}"
    directory = campaign / rel
    directory.mkdir()
    selected = 0
    if n_files == 0:
        (directory / "job_0.csv").write_text("lfn,bytes,rse\n", encoding="utf-8")
    for index in range(n_files):
        selected += file_bytes
        (directory / f"job_{index}.csv").write_text(
            f"lfn,bytes,rse\n/store/mc/PREMIX/f{index}.root,{file_bytes},{rse}\n",
            encoding="utf-8",
        )
    flag = "true" if shortfall else "false"
    (campaign / "links.csv").write_text(
        "source,dest,rate_gbps,rse,file_list,n_files,selected_bytes,target_bytes,shortfall\n"
        f"{source},{dest},{rate_gbps},{rse},{rel},{n_files},{selected},{selected},{flag}\n",
        encoding="utf-8",
    )
    return campaign


def publish_snapshot(
    directory: str | Path, *, matrix_text: str, controller_text: str, stamp: str
) -> Path:
    """Publish a version the way ``desired commit`` used to: no live marker."""
    from tckestrel.desired import _point_latest

    version = Path(directory) / stamp
    version.mkdir(parents=True)
    (version / "matrix.csv").write_text(matrix_text, encoding="utf-8")
    (version / "controller.yaml").write_text(controller_text, encoding="utf-8")
    _point_latest(version.parent, stamp)
    return version
