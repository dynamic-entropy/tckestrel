"""Operator desired state: a snapshot directory the run loop reloads."""

from __future__ import annotations

import fcntl
import os
import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path

import yaml

from tckestrel.config import Config, ConfigError, load_config, resolve_path
from tckestrel.home import controlroom
from tckestrel.matrix import Cell, MatrixError, load_cells
from tckestrel.plan import PlanError, jobs_for_rate, rates_for_cell

_STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{6}Z$")
_STATES = frozenset({"running", "paused", "stopped"})
_IDENTITY = (
    ("campaign_id", "campaign_id"),
    ("submit.condor_pool", "condor_pool"),
    ("submit.condor_schedd", "condor_schedd"),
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


def _stamp_link(link: Path) -> str:
    if not link.is_symlink():
        raise DesiredError(f"{link.name} is not a symlink")
    target = Path(os.readlink(link))
    if target.is_absolute() or len(target.parts) != 1 or not _STAMP.match(target.name):
        raise DesiredError(
            f"{link.name} must name a snapshot directory YYYY-MM-DDTHHMMSSZ"
        )
    return target.name


def load_desired(directory: str | Path, bootstrap: Config) -> DesiredState:
    """Follow ``latest`` once and read ``matrix.csv`` plus ``controller.yaml``."""
    root = Path(directory)
    latest = root / "latest"
    if not latest.is_symlink():
        raise DesiredError("latest is not a symlink")
    snapshot = root / _stamp_link(latest)
    return _adopt_snapshot(snapshot, bootstrap)


def _adopt_snapshot(
    snapshot: Path,
    bootstrap: Config | None,
    *,
    home: Path | None = None,
) -> DesiredState:
    matrix_path = snapshot / "matrix.csv"
    controller_path = snapshot / "controller.yaml"
    if not matrix_path.is_file():
        raise DesiredError("matrix.csv is missing")
    if not controller_path.is_file():
        raise DesiredError("controller.yaml is missing")
    raw = _read_controller(controller_path)
    state, reason = _require_control(raw)
    _require_sibling_matrix(raw.get("matrix"), snapshot)
    if home is not None:
        campaign_home = home
    elif bootstrap is not None:
        campaign_home = bootstrap.home
    else:
        raise DesiredError("snapshot has no home")
    try:
        loaded = load_config(
            controller_path,
            path_base=campaign_home,
            home=campaign_home,
            matrix_base=snapshot,
        )
    except ConfigError as exc:
        raise DesiredError(str(exc)) from exc
    adopted = replace(
        loaded,
        matrix=matrix_path.resolve(),
        source_path=bootstrap.source_path if bootstrap is not None else controller_path,
        home=campaign_home,
    )
    if bootstrap is not None:
        _require_identity(bootstrap, adopted)
    try:
        cells = load_cells(matrix_path)
    except MatrixError as exc:
        raise DesiredError(str(exc)) from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise DesiredError(f"matrix.csv: {exc}") from exc
    if adopted.plan.rate_sets is not None or adopted.plan.target_rate_gbps > 0:
        for cell in cells:
            try:
                if adopted.plan.rate_sets is not None:
                    rates_for_cell(cell.rate_gbps, adopted)
                else:
                    jobs_for_rate(cell.rate_gbps, adopted.plan.target_rate_gbps)
            except PlanError as exc:
                raise DesiredError(str(exc)) from exc
    return DesiredState(
        name=snapshot.name,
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
    snapshot = _write_snapshot(
        directory,
        matrix_text=matrix_text,
        controller_text=controller_text,
        stamp=stamp,
    )
    _point_latest(snapshot.parent, stamp)
    return snapshot


def _write_snapshot(
    directory: str | Path,
    *,
    matrix_text: str,
    controller_text: str,
    stamp: str,
) -> Path:
    """Write one snapshot directory. ``latest`` stays where it is."""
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
    return snapshot


def _point_latest(root: Path, stamp: str) -> None:
    pending = root / "latest.new"
    if pending.is_symlink() or pending.exists():
        pending.unlink()
    pending.symlink_to(stamp)
    pending.replace(root / "latest")


def _point_latest_if_absent(root: Path, stamp: str) -> bool:
    """Point ``latest`` at ``stamp`` when nothing is published yet."""
    try:
        (root / "latest").symlink_to(stamp)
    except FileExistsError:
        return False
    return True


def utc_stamp(now: datetime | None = None) -> str:
    moment = now if now is not None else datetime.now(timezone.utc)
    return moment.strftime("%Y-%m-%dT%H%M%SZ")


def _controller_for_snapshot(text: str) -> str:
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise DesiredError(f"controller.yaml: {exc}") from exc
    if not isinstance(raw, dict):
        raise DesiredError("controller.yaml must be a mapping")
    raw["matrix"] = "matrix.csv"
    if raw.get("state") in (None, "") and raw.get("reason") in (None, ""):
        raw["state"] = "running"
        raw["reason"] = "start"
    return yaml.safe_dump(raw, sort_keys=False)


@contextmanager
def _seed_lock(root: Path) -> Iterator[None]:
    """One seeder publishes ``latest``. The next waits, then sees that link."""
    root.mkdir(parents=True, exist_ok=True)
    handle = (root / "seed.lock").open("a", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()


def seed_latest(config: Config, *, stamp: str | None = None) -> Path | None:
    """Copy the seed into ``controlroom`` when ``latest`` is missing."""
    root = controlroom(config.home)
    with _seed_lock(root):
        return _seed_latest(config, root, stamp)


def _seed_latest(config: Config, root: Path, stamp: str | None) -> Path | None:
    latest = root / "latest"
    if latest.is_symlink():
        return None
    if latest.exists():
        raise DesiredError("latest is not a symlink")
    if config.source_path is None or not config.source_path.is_file():
        raise DesiredError("controller.yaml is missing")
    matrix_path = config.home / "matrix.csv"
    if not matrix_path.is_file():
        raise DesiredError(f"matrix.csv not found: {matrix_path}")
    issued = stamp or utc_stamp()
    try:
        snapshot = _write_snapshot(
            root,
            matrix_text=matrix_path.read_text(encoding="utf-8"),
            controller_text=_controller_for_snapshot(
                config.source_path.read_text(encoding="utf-8")
            ),
            stamp=issued,
        )
    except DesiredError:
        if latest.is_symlink():
            return None
        raise
    try:
        _adopt_snapshot(snapshot, config)
    except DesiredError:
        shutil.rmtree(snapshot)
        if latest.is_symlink():
            return None
        raise
    try:
        _freeze_snapshot(snapshot)
    except OSError as exc:
        shutil.rmtree(snapshot)
        raise DesiredError(f"snapshot could not be made read-only: {exc}") from exc
    if not _point_latest_if_absent(root, issued):
        _thaw_snapshot(snapshot)
        shutil.rmtree(snapshot)
        return None
    return snapshot


def open_campaign(config_path: str | None = None) -> Config:
    """The snapshot ``latest`` names, or the seed when that link is absent.

    A present ``latest`` is the campaign. The seed file and the home
    ``matrix.csv`` are read only to create the first snapshot.
    """
    from tckestrel.config import open_seed
    from tckestrel.home import remember_home

    home = remember_home()
    latest = controlroom(home) / "latest"
    if not latest.is_symlink() and not latest.exists():
        return open_seed(config_path)
    loaded = _adopt_snapshot(
        controlroom(home) / _stamp_link(latest),
        None,
        home=home,
    )
    if loaded.config is None:
        raise DesiredError("snapshot has no controller")
    return loaded.config


def active_config(seed: Config) -> Config:
    """The snapshot ``latest`` names, or the seed when no snapshot exists."""
    latest = controlroom(seed.home) / "latest"
    if not latest.is_symlink() and not latest.exists():
        return seed
    loaded = load_desired(controlroom(seed.home), seed)
    if loaded.config is None:
        raise DesiredError("snapshot has no controller")
    return loaded.config


def open_draft(config: Config, *, stamp: str | None = None) -> Path:
    """Copy ``latest`` into a new stamp and point ``draft`` at it."""
    root = controlroom(config.home)
    with _draft_lock(root):
        return _open_draft(config, root, stamp)


def _open_draft(config: Config, root: Path, stamp: str | None) -> Path:
    latest = root / "latest"
    if not latest.is_symlink():
        raise DesiredError("latest is missing")
    draft = root / "draft"
    if draft.is_symlink() or draft.exists():
        raise DesiredError("draft already exists")
    source = root / _stamp_link(latest)
    issued = stamp or utc_stamp()
    if not _STAMP.match(issued):
        raise DesiredError("snapshot name must be YYYY-MM-DDTHHMMSSZ")
    dest = root / issued
    if dest.exists():
        raise DesiredError(f"snapshot exists: {issued}")
    dest.mkdir()
    try:
        (dest / "controller.yaml").write_text(
            _matrix_key_is_sibling(
                (source / "controller.yaml").read_text(encoding="utf-8")
            ),
            encoding="utf-8",
        )
        (dest / "matrix.csv").write_text(
            (source / "matrix.csv").read_text(encoding="utf-8"),
            encoding="utf-8",
        )
        draft.symlink_to(issued)
    except Exception:
        shutil.rmtree(dest)
        raise
    return dest


def commit_draft(config: Config) -> Path:
    """Point ``latest`` at ``draft`` after the draft parses. Leave both on failure."""
    root = controlroom(config.home)
    with _draft_lock(root):
        return _commit_draft(config, root)


def _commit_draft(config: Config, root: Path) -> Path:
    draft = root / "draft"
    if not draft.is_symlink():
        raise DesiredError("draft is missing")
    name = _stamp_link(draft)
    current = load_desired(root, config)
    if current.config is None:
        raise DesiredError("snapshot has no controller")
    _adopt_snapshot(root / name, current.config)
    try:
        _freeze_history(root)
    except OSError as exc:
        raise DesiredError(f"snapshot could not be made read-only: {exc}") from exc
    pending = root / "latest.new"
    if pending.is_symlink() or pending.exists():
        pending.unlink()
    pending.symlink_to(name)
    pending.replace(root / "latest")
    if draft.is_symlink() or draft.exists():
        draft.unlink()
    return root / name


@contextmanager
def _draft_lock(root: Path) -> Iterator[None]:
    """One process creates or publishes a draft. The other waits.

    Commit clears the write bits on every snapshot directory before it
    moves ``latest``. The next ``desired new`` waits until that scan
    finishes. A draft link that is already present still fails with
    ``draft already exists``.
    """
    root.mkdir(parents=True, exist_ok=True)
    handle = (root / "draft.lock").open("a", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()


def _thaw_snapshot(snapshot: Path) -> None:
    if snapshot.exists():
        snapshot.chmod(snapshot.stat().st_mode | 0o200)


def _freeze_snapshot(snapshot: Path) -> None:
    """Clear the write bits on a published snapshot.

    The directory is history. The next change is a new draft, which
    ``desired new`` writes as a fresh copy.
    """
    for path in (snapshot / "controller.yaml", snapshot / "matrix.csv", snapshot):
        if not path.exists():
            continue
        path.chmod(path.stat().st_mode & ~0o222)


def _freeze_history(root: Path) -> None:
    for child in root.iterdir():
        if child.is_dir() and _STAMP.match(child.name):
            _freeze_snapshot(child)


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


def _matrix_key_is_sibling(text: str) -> str:
    """Point each top-level ``matrix`` value at this snapshot's ``matrix.csv``.

    The span is the value as written. An alias is the ``*name`` token, so the
    anchored text stays for any other key that uses it. Comments outside the
    value stay as they were.
    """
    _require_scalar_matrix(text)
    spans = _matrix_value_spans(text)
    if not spans:
        raise DesiredError("matrix must name matrix.csv in the snapshot")
    rewritten = text
    for start, end in sorted(spans, reverse=True):
        chunk = rewritten[start:end]
        rewritten = rewritten[:start] + _matrix_replacement(chunk) + rewritten[end:]
    return rewritten


def _require_scalar_matrix(text: str) -> None:
    """Reject a top-level ``matrix`` whose resolved value is not a scalar.

    An alias resolves to the anchored node, so this sees the value and not
    the ``*name`` token.
    """
    try:
        loader = yaml.SafeLoader(text)
        try:
            node = loader.get_single_node()
        finally:
            loader.dispose()
    except yaml.YAMLError as exc:
        raise DesiredError(f"controller.yaml: {exc}") from exc
    if not isinstance(node, yaml.MappingNode):
        raise DesiredError("controller.yaml must be a mapping")
    values = [
        value
        for key, value in node.value
        if isinstance(key, yaml.ScalarNode) and key.value == "matrix"
    ]
    if not values or any(not isinstance(value, yaml.ScalarNode) for value in values):
        raise DesiredError("matrix must name matrix.csv in the snapshot")


def _matrix_value_spans(text: str) -> list[tuple[int, int]]:
    """Source spans of each top-level ``matrix`` value, including aliases."""
    spans: list[tuple[int, int]] = []
    frames: list[dict[str, str]] = []
    want_value = False
    try:
        events = yaml.parse(text)
    except yaml.YAMLError as exc:
        raise DesiredError(f"controller.yaml: {exc}") from exc
    for event in events:
        if isinstance(event, yaml.MappingStartEvent):
            if want_value:
                raise DesiredError("matrix must name matrix.csv in the snapshot")
            frames.append({"kind": "map", "phase": "key"})
            continue
        if isinstance(event, yaml.SequenceStartEvent):
            if want_value:
                raise DesiredError("matrix must name matrix.csv in the snapshot")
            frames.append({"kind": "seq"})
            continue
        if isinstance(event, (yaml.MappingEndEvent, yaml.SequenceEndEvent)):
            frames.pop()
            if frames and frames[-1].get("phase") == "value":
                frames[-1]["phase"] = "key"
            continue
        if not isinstance(event, (yaml.ScalarEvent, yaml.AliasEvent)):
            continue
        if want_value:
            spans.append(_occurrence_span(text, event))
            want_value = False
            _finish_value(frames)
            continue
        frame = frames[-1] if frames else None
        if frame is None or frame.get("kind") != "map" or frame.get("phase") != "key":
            _finish_value(frames)
            continue
        frame["phase"] = "value"
        if len(frames) == 1 and isinstance(event, yaml.ScalarEvent) and event.value == "matrix":
            want_value = True
    return spans


def _finish_value(frames: list[dict[str, str]]) -> None:
    if frames and frames[-1].get("kind") == "map" and frames[-1].get("phase") == "value":
        frames[-1]["phase"] = "key"


def _occurrence_span(text: str, event: yaml.ScalarEvent | yaml.AliasEvent) -> tuple[int, int]:
    """The value text. An anchor marker in front of a scalar stays put."""
    start = event.start_mark.index
    end = event.end_mark.index
    anchor = event.anchor if isinstance(event, yaml.ScalarEvent) else None
    if not anchor:
        return start, end
    token = f"&{anchor}"
    chunk = text[start:end]
    if not chunk.startswith(token):
        return start, end
    rest = chunk[len(token) :]
    whitespace = len(rest) - len(rest.lstrip(" \t\r\n"))
    if whitespace == 0:
        return start, end
    return start + len(token) + whitespace, end


def _matrix_replacement(chunk: str) -> str:
    replacement = "matrix.csv"
    if chunk.endswith("\r\n"):
        return replacement + "\r\n"
    if chunk.endswith("\n"):
        return replacement + "\n"
    return replacement


def _require_sibling_matrix(raw_matrix: object, snapshot: Path) -> None:
    sibling = (snapshot / "matrix.csv").resolve()
    if not isinstance(raw_matrix, str) or not raw_matrix.strip():
        raise DesiredError("matrix must name matrix.csv in the snapshot")
    if resolve_path(raw_matrix.strip(), snapshot) != sibling:
        raise DesiredError("matrix must name matrix.csv in the snapshot")


def _identity(config: Config, name: str) -> object:
    if name == "campaign_id":
        return config.campaign_id
    if name == "condor_pool":
        return config.submit.condor_pool
    if name == "condor_schedd":
        return config.submit.condor_schedd
    raise DesiredError(f"unknown identity {name}")


def _require_identity(bootstrap: Config, adopted: Config) -> None:
    for label, name in _IDENTITY:
        if _identity(adopted, name) != _identity(bootstrap, name):
            raise DesiredError(f"{label} changed")
