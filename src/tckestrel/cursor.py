"""Per-cell sidecar cursor (memory + JSON on disk)."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path

from tckestrel.config import Config


class CursorError(ValueError):
    """LFN cursor file could not be read or written."""


@dataclass
class CursorState:
    next_index: int
    updated_unix: float


def cursor_file(config: Config) -> Path:
    if config.filelists_dir is None:
        raise CursorError("filelists_dir is required to persist the LFN cursor")
    return config.filelists_dir / ".tckestrel" / "lfn_cursor.json"


def cell_key(source: str, dest: str) -> str:
    return f"{source}__{dest}"


class LfnCursor:
    """Next unused sidecar row per ``(source, dest)``.

    ``path=None`` keeps the cursor in memory for one process (one submit of N
    jobs still gets disjoint slices). A path under ``filelists_dir/.tckestrel``
    survives so replenish continues further down the list.
    """

    def __init__(self, path: Path | None = None) -> None:
        self.path = path
        self._mem: dict[str, CursorState] = {}
        if path is not None and path.is_file():
            raw = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise CursorError(f"cursor file is not an object: {path}")
            for key, row in raw.items():
                if not isinstance(row, dict):
                    raise CursorError(f"cursor entry {key} is not an object")
                self._mem[key] = CursorState(
                    next_index=int(row["next_index"]),
                    updated_unix=float(row["updated_unix"]),
                )

    def next_index(self, source: str, dest: str) -> int:
        state = self._mem.get(cell_key(source, dest))
        if state is None:
            return 0
        return state.next_index

    def updated_unix(self, source: str, dest: str) -> float | None:
        state = self._mem.get(cell_key(source, dest))
        if state is None:
            return None
        return state.updated_unix

    def commit(
        self,
        source: str,
        dest: str,
        next_index: int,
        *,
        now: float | None = None,
    ) -> None:
        if next_index < 0:
            raise CursorError("cursor next_index must be >= 0")
        self._mem[cell_key(source, dest)] = CursorState(
            next_index=next_index,
            updated_unix=time.time() if now is None else now,
        )
        self._flush()

    def _flush(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            key: {"next_index": state.next_index, "updated_unix": state.updated_unix}
            for key, state in self._mem.items()
        }
        self.path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
