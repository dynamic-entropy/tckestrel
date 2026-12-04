"""LFN to PFN lookup used while stamping a cell.

Production uses :class:`tckestrel.lfn2pfn.TfcBackend`. Tests pass
:class:`MappingBackend`.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Protocol


class RucioBackend(Protocol):
    def lfns2pfns(self, rse: str, lfns: list[str]) -> dict[str, str]: ...


class MappingBackend:
    """Fixed map or factory. Counts calls so tests can see each stamp."""

    def __init__(self, pfns: dict[str, str] | Callable[[str, list[str]], dict[str, str]]) -> None:
        self._pfns = pfns
        self.calls = 0

    def lfns2pfns(self, rse: str, lfns: list[str]) -> dict[str, str]:
        self.calls += 1
        if callable(self._pfns):
            return self._pfns(rse, lfns)
        return {lfn: self._pfns[lfn] for lfn in lfns}
