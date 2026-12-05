"""Campaign directory named by ``TCKESTREL_HOME``.

The process reads the variable once. A later change is ignored. An unset or
empty variable means the current directory at that first read.
"""

from __future__ import annotations

import os
from pathlib import Path

ENV = "TCKESTREL_HOME"

_REMEMBERED: Path | None = None


class HomeError(ValueError):
    """``TCKESTREL_HOME`` is not a usable campaign directory."""


def forget_home() -> None:
    """Drop the remembered path. Tests call this between processes."""
    global _REMEMBERED
    _REMEMBERED = None


def remember_home(cwd: Path | None = None) -> Path:
    """Resolve the campaign directory once and keep that absolute path."""
    global _REMEMBERED
    if _REMEMBERED is not None:
        return _REMEMBERED
    raw = os.environ.get(ENV, "")
    text = raw.strip()
    if text:
        path = Path(os.path.expanduser(text)).resolve()
    else:
        path = (cwd if cwd is not None else Path.cwd()).resolve()
    if not path.is_dir():
        raise HomeError(f"{ENV} is not a directory: {path}")
    _REMEMBERED = path
    return path


def controller_path(home: Path, config_arg: str | None) -> Path:
    """``-c`` when it is passed, otherwise ``controller.yaml`` in the home.

    A relative ``-c`` is joined to the home. An absolute ``-c`` is that path.
    """
    if not config_arg:
        return home / "controller.yaml"
    path = Path(os.path.expanduser(config_arg))
    if path.is_absolute():
        return path
    return home / path


def controlroom(home: Path) -> Path:
    return home / "controlroom"


def prepare_dir(home: Path) -> Path:
    return home / "prepare"


def run_dir(home: Path) -> Path:
    return home / "run"


def job_dir(home: Path, source: str, dest: str, index: int) -> Path:
    return run_dir(home) / "jobs" / f"{source}__{dest}" / str(index)
