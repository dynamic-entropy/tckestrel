"""Operator desired state: ``controller.yaml`` and ``matrix.csv`` in the home.

The operator edits those two files. The run loop adopts an edit once it is
valid and has been the same for two reads in a row, and saves each adopted
version under ``controlroom/``. ``controlroom/latest`` is the version in
force. The loop runs from that saved copy, so a file that is half edited, or
broken, never reaches the queue.
"""

from __future__ import annotations

import logging
import os
import re
import shutil
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from tckestrel.config import Config, ConfigError, campaign_control, load_config
from tckestrel.home import controller_path, controlroom, remember_home
from tckestrel.matrix import Cell, MatrixError, load_cells
from tckestrel.plan import PlanError, rates_for_cell

log = logging.getLogger("tckestrel.run")

_STAMP_FORMAT = "%Y-%m-%dT%H%M%SZ"
_STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{6}Z$")
_STAGING = ".staging"
# Present once the home files are the source. Without it, ``latest`` was
# published by the older draft and commit flow and is newer than the home.
_LIVE_MARKER = "live"


class DesiredError(ValueError):
    """The desired state could not be adopted."""


@dataclass(frozen=True)
class DesiredState:
    """One version. ``name`` is its directory under ``controlroom``."""

    name: str
    state: str
    reason: str
    cells: tuple[Cell, ...]
    config: Config | None = None


@dataclass(frozen=True)
class LiveFiles:
    """The bytes of both files from one read."""

    controller: bytes
    matrix: bytes


def _read(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except FileNotFoundError as exc:
        raise DesiredError(f"{path.name} is missing: {path}") from exc
    except OSError as exc:
        raise DesiredError(f"{path.name}: {exc}") from exc


def read_live(home: Path, controller: Path) -> LiveFiles:
    return LiveFiles(_read(controller), _read(home / "matrix.csv"))


def read_version(root: Path, name: str) -> LiveFiles:
    directory = root / name
    return LiveFiles(_read(directory / "controller.yaml"), _read(directory / "matrix.csv"))


def load_files(
    controller: Path,
    matrix: Path,
    *,
    home: Path,
    name: str,
    current: Config | None = None,
) -> DesiredState:
    """Validate one controller and matrix pair. ``current`` pins the identity."""
    state, reason = _require_control(_parse_controller(_read(controller)))
    try:
        config = load_config(
            controller,
            path_base=home,
            home=home,
            matrix_base=matrix.parent,
        )
    except ConfigError as exc:
        raise DesiredError(str(exc)) from exc
    if current is not None:
        _require_identity(current, config)
    try:
        cells = load_cells(matrix)
        for cell in cells:
            rates_for_cell(cell.rate_gbps, config)
    except (MatrixError, PlanError) as exc:
        raise DesiredError(str(exc)) from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise DesiredError(f"matrix.csv: {exc}") from exc
    return DesiredState(
        name=name,
        state=state,
        reason=reason,
        cells=tuple(cells),
        config=config,
    )


def load_live(
    home: Path, controller: Path, current: Config | None = None
) -> DesiredState:
    """Validate the home files as they are now, without adopting them."""
    return load_files(
        controller, home / "matrix.csv", home=home, name="live", current=current
    )


def load_version(
    root: Path, name: str, *, home: Path, current: Config | None = None
) -> DesiredState:
    directory = root / name
    return load_files(
        directory / "controller.yaml",
        directory / "matrix.csv",
        home=home,
        name=name,
        current=current,
    )


def latest_name(root: Path) -> str | None:
    """The version in force. ``None`` before the first ``tckestrel run``."""
    latest = root / "latest"
    if not latest.is_symlink():
        if latest.exists():
            raise DesiredError("latest is not a symlink")
        return None
    return _stamp_link(latest)


def load_desired(directory: str | Path, bootstrap: Config) -> DesiredState:
    """Read the version ``latest`` names."""
    root = Path(directory)
    name = latest_name(root)
    if name is None:
        raise DesiredError("latest is missing")
    return load_version(root, name, home=bootstrap.home, current=bootstrap)


def version_names(root: Path) -> list[str]:
    """Adopted versions, oldest first. An unpublished old draft is left out."""
    if not root.is_dir():
        return []
    draft = root / "draft"
    skipped = os.readlink(draft) if draft.is_symlink() else ""
    return sorted(
        child.name
        for child in root.iterdir()
        if child.is_dir()
        and not child.is_symlink()
        and _STAMP.match(child.name)
        and child.name != skipped
    )


def open_campaign(config_path: str | None = None) -> Config:
    """The version in force, or the home files before the first run."""
    home = remember_home()
    root = controlroom(home)
    name = latest_name(root)
    loaded = (
        load_live(home, controller_path(home, config_path))
        if name is None
        else load_version(root, name, home=home)
    )
    if loaded.config is None:
        raise DesiredError("controller.yaml has no configuration")
    return loaded.config


class LiveConfig:
    """Follows the home files and holds the version in force.

    Only the process that holds ``run/tckestrel.lock`` creates versions.
    """

    def __init__(self, home: Path, controller: Path) -> None:
        self.home = home
        self.controller = controller
        self.root = controlroom(home)
        self.current: DesiredState | None = None
        # Why the home files are not in force. Empty when they are, or when
        # they are valid and waiting for the next read.
        self.error = ""
        self._adopted: LiveFiles | None = None
        self._waiting: LiveFiles | None = None

    def start(self) -> DesiredState:
        """Resume the version in force, then adopt the home files at once.

        A bad home file keeps the saved version. With no saved version it
        raises.
        """
        self.root.mkdir(parents=True, exist_ok=True)
        name = latest_name(self.root)
        if name is not None:
            published = not (self.root / _LIVE_MARKER).exists()
            try:
                self.current = load_version(self.root, name, home=self.home)
                self._adopted = read_version(self.root, name)
            except DesiredError as exc:
                if published:
                    raise
                log.warning("desired: %s cannot be read: %s; using the home files", name, exc)
            else:
                if published:
                    self._import_published(name, self._adopted)
        try:
            files = read_live(self.home, self.controller)
            if files != self._adopted:
                self._adopt(files)
        except DesiredError as exc:
            if self.current is None:
                raise
            self._reject(exc)
        (self.root / _LIVE_MARKER).touch()
        if self.current is None:
            raise DesiredError("no desired state")
        return self.current

    def poll(self) -> DesiredState:
        """Read the home files once. Adopt an edit the previous read also saw."""
        if self.current is None:
            raise DesiredError("no desired state")
        try:
            files = read_live(self.home, self.controller)
            if files == self._adopted:
                if self.error or self._waiting is not None:
                    log.info("desired: home files match %s again", self.current.name)
                self.error = ""
                self._waiting = None
            elif files != self._waiting:
                self._waiting = files
                load_live(self.home, self.controller, self.current.config)
                self.error = ""
                log.info("desired: edit seen; adopting it next pass if it is unchanged")
            else:
                self._adopt(files)
        except DesiredError as exc:
            self._reject(exc)
        return self.current

    def _reject(self, exc: DesiredError) -> None:
        text = str(exc)
        if text != self.error and self.current is not None:
            log.warning("desired state rejected: %s; keeping %s", text, self.current.name)
        self.error = text

    def _adopt(self, files: LiveFiles) -> None:
        current = self.current.config if self.current is not None else None
        try:
            self.current = _save_version(self.root, files, home=self.home, current=current)
        except OSError as exc:
            raise DesiredError(f"version could not be saved: {exc}") from exc
        self._adopted = files
        self._waiting = None
        self.error = ""

    def _import_published(self, name: str, files: LiveFiles) -> None:
        """Copy a version from the draft and commit flow over older home files.

        Those home files were read only once, to create the first version.
        Adopting them now would undo every commit since.
        """
        targets = (
            (self.controller, files.controller, _same_controller),
            (self.home / "matrix.csv", files.matrix, lambda old, new: old == new),
        )
        try:
            for path, wanted, same in targets:
                if path.is_file():
                    if same(path.read_bytes(), wanted):
                        continue
                    backup = _back_up(path)
                    log.warning("desired: %s was older than %s; kept it as %s", path, name, backup.name)
                _replace_file(path, wanted)
        except OSError as exc:
            raise DesiredError(f"{name} could not be copied to the home: {exc}") from exc


def restore_version(
    home: Path, controller: Path, name: str | None = None
) -> tuple[str, list[Path]]:
    """Copy a saved version over the home files. The run loop then adopts it.

    With no ``name``, take the newest version that differs from the one in
    force. Home files that are not saved in any version are backed up.
    """
    root = controlroom(home)
    active = latest_name(root)
    if active is None:
        raise DesiredError("there is no saved version yet")
    names = version_names(root)
    if name is None:
        in_force = read_version(root, active)
        older = [item for item in names if item < active]
        name = next(
            (item for item in reversed(older) if read_version(root, item) != in_force),
            None,
        )
        if name is None:
            raise DesiredError("there is no earlier version to restore")
    elif name not in names:
        raise DesiredError(f"no saved version {name}")
    load_version(
        root, name, home=home, current=load_version(root, active, home=home).config
    )
    wanted = read_version(root, name)
    saved = [read_version(root, item) for item in names]
    backups: list[Path] = []
    try:
        for path, new, known in (
            (controller, wanted.controller, {item.controller for item in saved}),
            (home / "matrix.csv", wanted.matrix, {item.matrix for item in saved}),
        ):
            if path.is_file() and path.read_bytes() not in known:
                backups.append(_back_up(path))
            _replace_file(path, new)
    except OSError as exc:
        raise DesiredError(f"home files could not be written: {exc}") from exc
    return name, backups


def utc_stamp(now: datetime | None = None) -> str:
    moment = now if now is not None else datetime.now(timezone.utc)
    return moment.strftime(_STAMP_FORMAT)


def _next_stamp(root: Path) -> str:
    """Now, or one second past the newest version, so names stay in order."""
    stamp = utc_stamp()
    names = [
        child.name for child in root.iterdir() if _STAMP.match(child.name)
    ]
    if names and max(names) >= stamp:
        newest = datetime.strptime(max(names), _STAMP_FORMAT)
        stamp = (newest + timedelta(seconds=1)).strftime(_STAMP_FORMAT)
    return stamp


def _save_version(
    root: Path, files: LiveFiles, *, home: Path, current: Config | None
) -> DesiredState:
    """Validate ``files``, save them read-only, and point ``latest`` at them."""
    staging = root / _STAGING
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)
    try:
        (staging / "controller.yaml").write_bytes(files.controller)
        (staging / "matrix.csv").write_bytes(files.matrix)
        load_version(root, _STAGING, home=home, current=current)
        stamp = _next_stamp(root)
        staging.rename(root / stamp)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    _freeze(root / stamp)
    adopted = load_version(root, stamp, home=home, current=current)
    _point_latest(root, stamp)
    return adopted


def _point_latest(root: Path, stamp: str) -> None:
    pending = root / "latest.new"
    if pending.is_symlink() or pending.exists():
        pending.unlink()
    pending.symlink_to(stamp)
    pending.replace(root / "latest")


def _freeze(version: Path) -> None:
    """Clear the write bits. A saved version is history."""
    for path in (version / "controller.yaml", version / "matrix.csv", version):
        path.chmod(path.stat().st_mode & ~0o222)


def _back_up(path: Path) -> Path:
    stamp = utc_stamp()
    backup = path.with_name(f"{path.name}.{stamp}.bak")
    count = 1
    while backup.exists():
        count += 1
        backup = path.with_name(f"{path.name}.{stamp}-{count}.bak")
    shutil.copyfile(path, backup)
    return backup


def _replace_file(path: Path, data: bytes) -> None:
    """Swap the whole file in one step. A symlink keeps pointing at its target."""
    target = path.resolve()
    pending = target.with_name(target.name + ".new")
    pending.write_bytes(data)
    if target.exists():
        shutil.copymode(target, pending)
    pending.replace(target)


def _stamp_link(link: Path) -> str:
    target = Path(os.readlink(link))
    if target.is_absolute() or len(target.parts) != 1 or not _STAMP.match(target.name):
        raise DesiredError(
            f"{link.name} must name a snapshot directory YYYY-MM-DDTHHMMSSZ"
        )
    return target.name


def _parse_controller(data: bytes) -> dict:
    try:
        raw = yaml.safe_load(data.decode("utf-8"))
    except (UnicodeDecodeError, yaml.YAMLError) as exc:
        raise DesiredError(f"controller.yaml: {exc}") from exc
    if not isinstance(raw, dict):
        raise DesiredError("controller.yaml must be a mapping")
    return raw


def controller_settings(data: bytes) -> dict[str, object]:
    """Dotted keys and values, with ``state`` and ``reason`` filled in."""
    raw = _parse_controller(data)
    state, reason = _require_control(raw)
    flat: dict[str, object] = {}

    def walk(prefix: str, value: object) -> None:
        if isinstance(value, dict) and value:
            for key, item in value.items():
                walk(f"{prefix}.{key}" if prefix else str(key), item)
        else:
            flat[prefix] = value

    walk("", raw)
    flat.pop("matrix", None)
    flat["state"] = state
    flat["reason"] = reason
    return flat


def _same_controller(old: bytes, new: bytes) -> bool:
    """Whether two controllers differ only in comments, layout, or ``reason``."""
    try:
        left, right = controller_settings(old), controller_settings(new)
    except DesiredError:
        return False
    left.pop("reason")
    right.pop("reason")
    return left == right


def _require_control(raw: dict) -> tuple[str, str]:
    try:
        return campaign_control(raw)
    except ConfigError as exc:
        raise DesiredError(str(exc)) from exc


def _require_identity(current: Config, adopted: Config) -> None:
    for label, old, new in (
        ("campaign_id", current.campaign_id, adopted.campaign_id),
        ("submit.condor_pool", current.submit.condor_pool, adopted.submit.condor_pool),
        ("submit.condor_schedd", current.submit.condor_schedd, adopted.submit.condor_schedd),
    ):
        if old != new:
            raise DesiredError(f"{label} changed")
