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
        "plan": {
            "max_job_rate_gbps": 0.1,
            "min_jobs_per_cell": 1,
            **(plan or {}),
        },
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
