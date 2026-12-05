"""Operator desired state: a snapshot directory the run loop reloads."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, replace
from pathlib import Path

import yaml

from tckestrel.config import Config, ConfigError, load_config, resolve_path
from tckestrel.matrix import Cell, MatrixError, load_cells
from tckestrel.plan import PlanError, jobs_for_rate

_STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{6}Z$")
_STATES = frozenset({"running", "paused", "stopped"})
_IDENTITY = (
    ("campaign_id", "campaign_id"),
    ("filelists_dir", "filelists_dir"),
    ("submit.condor_pool", "condor_pool"),
    ("submit.condor_schedd", "condor_schedd"),
    ("loop.desired_dir", "desired_dir"),
)


class DesiredError(ValueError):
    """The snapshot directory could not be adopted."""


@dataclass(frozen=True)
class DesiredState:
    """One published snapshot. ``name`` is the directory ``latest`` points at."""

    name: str
    state: str
    reason: str
    cells: tuple[Cell, ...]
    config: Config | None = None


def load_desired(directory: str | Path, bootstrap: Config) -> DesiredState:
    """Follow ``latest`` once and read ``matrix.csv`` plus ``controller.yaml``."""
    root = Path(directory)
    latest = root / "latest"
    if not latest.is_symlink():
        raise DesiredError("latest is not a symlink")
    raw_link = os.readlink(latest)
    target = Path(raw_link)
    if target.is_absolute() or len(target.parts) != 1 or not _STAMP.match(target.name):
        raise DesiredError(
            "latest must name a snapshot directory YYYY-MM-DDTHHMMSSZ"
        )
    snapshot = root / target
    matrix_path = snapshot / "matrix.csv"
    controller_path = snapshot / "controller.yaml"
    if not matrix_path.is_file():
        raise DesiredError("matrix.csv is missing")
    if not controller_path.is_file():
        raise DesiredError("controller.yaml is missing")
    raw = _read_controller(controller_path)
    state, reason = _require_control(raw)
    _require_sibling_matrix(raw.get("matrix"), snapshot)
    base = (
        bootstrap.source_path.parent
        if bootstrap.source_path is not None
        else Path.cwd()
    )
    try:
        loaded = load_config(controller_path, path_base=base)
    except ConfigError as exc:
        raise DesiredError(str(exc)) from exc
    adopted = replace(
        loaded,
        matrix=matrix_path.resolve(),
        source_path=bootstrap.source_path,
    )
    _require_identity(bootstrap, adopted)
    try:
        cells = load_cells(matrix_path)
    except MatrixError as exc:
        raise DesiredError(str(exc)) from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise DesiredError(f"matrix.csv: {exc}") from exc
    if adopted.plan.target_rate_gbps > 0:
        for cell in cells:
            try:
                jobs_for_rate(cell.rate_gbps, adopted.plan.target_rate_gbps)
            except PlanError as exc:
                raise DesiredError(str(exc)) from exc
    return DesiredState(
        name=target.name,
        state=state,
        reason=reason,
        cells=tuple(cells),
        config=adopted,
    )


def publish_snapshot(
    directory: str | Path,
    *,
    matrix_text: str,
    controller_text: str,
    stamp: str,
) -> Path:
    """Write one snapshot and point ``latest`` at it.

    The new directory is complete before ``latest.new`` is renamed over
    ``latest``.
    """
    if not _STAMP.match(stamp):
        raise DesiredError("snapshot name must be YYYY-MM-DDTHHMMSSZ")
    try:
        raw = yaml.safe_load(controller_text)
    except yaml.YAMLError as exc:
        raise DesiredError(f"controller.yaml: {exc}") from exc
    if not isinstance(raw, dict):
        raise DesiredError("controller.yaml must be a mapping")
    _require_control(raw)
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    snapshot = root / stamp
    if snapshot.exists():
        raise DesiredError(f"snapshot exists: {stamp}")
    snapshot.mkdir()
    (snapshot / "matrix.csv").write_text(matrix_text, encoding="utf-8")
    (snapshot / "controller.yaml").write_text(controller_text, encoding="utf-8")
    pending = root / "latest.new"
    if pending.is_symlink() or pending.exists():
        pending.unlink()
    pending.symlink_to(stamp)
    pending.replace(root / "latest")
    return snapshot


def _read_controller(path: Path) -> dict:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise DesiredError(f"controller.yaml: {exc}") from exc
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise DesiredError(f"controller.yaml: {exc}") from exc
    if not isinstance(raw, dict):
        raise DesiredError("controller.yaml must be a mapping")
    return raw


def _require_control(raw: dict) -> tuple[str, str]:
    state = raw.get("state")
    reason = raw.get("reason")
    if not isinstance(state, str) or state not in _STATES:
        raise DesiredError("state must be running, paused, or stopped")
    if not isinstance(reason, str) or not reason.strip():
        raise DesiredError("reason is empty")
    return state, reason.strip()


def _require_sibling_matrix(raw_matrix: object, snapshot: Path) -> None:
    sibling = (snapshot / "matrix.csv").resolve()
    if not isinstance(raw_matrix, str) or not raw_matrix.strip():
        raise DesiredError("matrix must name matrix.csv in the snapshot")
    if resolve_path(raw_matrix.strip(), snapshot) != sibling:
        raise DesiredError("matrix must name matrix.csv in the snapshot")


def _identity(config: Config, name: str) -> object:
    if name == "campaign_id":
        return config.campaign_id
    if name == "filelists_dir":
        return config.filelists_dir
    if name == "condor_pool":
        return config.submit.condor_pool
    if name == "condor_schedd":
        return config.submit.condor_schedd
    return config.loop.desired_dir


def _require_identity(bootstrap: Config, adopted: Config) -> None:
    for label, name in _IDENTITY:
        if _identity(adopted, name) != _identity(bootstrap, name):
            raise DesiredError(f"{label} changed")
