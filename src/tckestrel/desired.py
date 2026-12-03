"""Operator desired state: a snapshot directory the run loop reloads."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from tckestrel.matrix import Cell, MatrixError, load_cells
from tckestrel.plan import PlanError, jobs_for_rate

_STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{6}Z$")
_STATES = frozenset({"running", "paused", "stopped"})
_CONTROL_KEYS = frozenset({"state", "reason"})


class DesiredError(ValueError):
    """The snapshot directory could not be adopted."""


@dataclass(frozen=True)
class DesiredState:
    """One published snapshot. ``name`` is the directory ``latest`` points at."""

    name: str
    state: str
    reason: str
    cells: tuple[Cell, ...]


def load_desired(directory: str | Path, *, target_rate_gbps: float) -> DesiredState:
    """Follow ``latest`` once and read ``matrix.csv`` plus ``control.yaml``."""
    root = Path(directory)
    latest = root / "latest"
    if not latest.is_symlink():
        raise DesiredError("latest is not a symlink")
    raw = os.readlink(latest)
    target = Path(raw)
    if target.is_absolute() or len(target.parts) != 1 or not _STAMP.match(target.name):
        raise DesiredError(
            "latest must name a snapshot directory YYYY-MM-DDTHHMMSSZ"
        )
    snapshot = root / target
    matrix_path = snapshot / "matrix.csv"
    control_path = snapshot / "control.yaml"
    if not matrix_path.is_file():
        raise DesiredError("matrix.csv is missing")
    if not control_path.is_file():
        raise DesiredError("control.yaml is missing")
    state, reason = _control(control_path)
    try:
        cells = load_cells(matrix_path)
    except MatrixError as exc:
        raise DesiredError(str(exc)) from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise DesiredError(f"matrix.csv: {exc}") from exc
    if target_rate_gbps > 0:
        for cell in cells:
            try:
                jobs_for_rate(cell.rate_gbps, target_rate_gbps)
            except PlanError as exc:
                raise DesiredError(str(exc)) from exc
    return DesiredState(
        name=target.name,
        state=state,
        reason=reason,
        cells=tuple(cells),
    )


def publish_snapshot(
    directory: str | Path,
    *,
    matrix_text: str,
    state: str,
    reason: str,
    stamp: str,
) -> Path:
    """Write one snapshot and point ``latest`` at it.

    The new directory is complete before ``latest.new`` is renamed over
    ``latest``.
    """
    if not _STAMP.match(stamp):
        raise DesiredError("snapshot name must be YYYY-MM-DDTHHMMSSZ")
    state = _require_state(state)
    if not str(reason).strip():
        raise DesiredError("reason is empty")
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    snapshot = root / stamp
    if snapshot.exists():
        raise DesiredError(f"snapshot exists: {stamp}")
    snapshot.mkdir()
    (snapshot / "matrix.csv").write_text(matrix_text, encoding="utf-8")
    control = {"state": state, "reason": str(reason).strip()}
    (snapshot / "control.yaml").write_text(
        yaml.safe_dump(control, sort_keys=False),
        encoding="utf-8",
    )
    pending = root / "latest.new"
    if pending.is_symlink() or pending.exists():
        pending.unlink()
    pending.symlink_to(stamp)
    pending.replace(root / "latest")
    return snapshot


def _require_state(state: object) -> str:
    if not isinstance(state, str) or state not in _STATES:
        raise DesiredError("state must be running, paused, or stopped")
    return state


def _control(path: Path) -> tuple[str, str]:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise DesiredError(f"control.yaml: {exc}") from exc
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise DesiredError(f"control.yaml: {exc}") from exc
    if not isinstance(raw, dict):
        raise DesiredError("control.yaml must be a mapping")
    extra = sorted(set(raw) - _CONTROL_KEYS)
    missing = sorted(_CONTROL_KEYS - set(raw))
    if extra or missing:
        raise DesiredError("control.yaml keys must be state and reason")
    state = _require_state(raw.get("state"))
    reason = raw.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        raise DesiredError("reason is empty")
    return state, reason.strip()
