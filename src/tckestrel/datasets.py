"""Pick the data tiers for each matrix pair.

Rules are Rucio expressions over the matrix sites. The rule whose matched
set sits inside every other rule that also contains the pair wins.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

from tckestrel.rse_expression import ExpressionError, RSESite, match_sites

_TIER = re.compile(r"^[A-Za-z][A-Za-z0-9-]*$")


class DatasetError(ValueError):
    """A dataset rule could not be applied."""


@dataclass(frozen=True)
class DatasetRule:
    src_expression: str
    dest_expression: str
    types: tuple[str, ...]


@dataclass(frozen=True)
class _Compiled:
    rule: DatasetRule
    src: frozenset[str]
    dest: frozenset[str]


def parse_types(raw: object) -> tuple[str, ...]:
    """``AOD, AODSIM`` or a list of tier names. Order is kept, duplicates drop."""
    if isinstance(raw, str):
        parts = [part.strip() for part in raw.split(",")]
    elif isinstance(raw, list):
        parts = []
        for item in raw:
            if not isinstance(item, str):
                raise DatasetError("types entries must be strings")
            parts.append(item.strip())
    else:
        raise DatasetError("types must be a string or a list of data tiers")
    if not parts or any(not part for part in parts):
        raise DatasetError("types must name at least one data tier")
    chosen: list[str] = []
    for part in parts:
        if _TIER.fullmatch(part) is None:
            raise DatasetError(f"types entry {part!r} is not a data tier")
        if part not in chosen:
            chosen.append(part)
    return tuple(chosen)


def tier_regexp(types: Sequence[str]) -> str | None:
    """Pattern for one whole LFN path segment, sent to Oracle ``REGEXP_LIKE``.

    The replica query binds it on ``rep.name``. RSE expressions are evaluated
    in Python against site names and ``rse_attr_map`` pairs, and they are not
    part of this pattern. ``AOD`` matches ``/AOD/`` and does not match
    ``/AODSIM/`` or ``/MINIAOD/``. A campaign tier list stays far under
    Oracle's 512-byte pattern limit.
    """
    if not types:
        return None
    body = "|".join(re.escape(tier) for tier in types)
    return rf"(^|/)({body})(/|$)"


def resolve_datasets(
    rules: Sequence[DatasetRule],
    cells: Sequence[tuple[str, str]],
    sources: Sequence[RSESite],
    dests: Sequence[RSESite],
) -> dict[tuple[str, str], tuple[str, ...]]:
    """Tiers for each pair. An empty tuple means the pair stays unfiltered.

    A rule side that matches no site on that axis is an error. Two rules
    that both contain a pair, with neither matched set inside the other,
    are an error.
    """
    compiled: list[_Compiled] = []
    for rule in rules:
        try:
            src = frozenset(match_sites(rule.src_expression, sources))
            dest = frozenset(match_sites(rule.dest_expression, dests))
        except ExpressionError as exc:
            raise DatasetError(str(exc)) from exc
        if not src:
            raise DatasetError(
                f"src_expression {rule.src_expression!r} matches no matrix source"
            )
        if not dest:
            raise DatasetError(
                f"dest_expression {rule.dest_expression!r} matches no matrix dest"
            )
        compiled.append(_Compiled(rule, src, dest))

    chosen: dict[tuple[str, str], tuple[str, ...]] = {}
    for source, dest in cells:
        chosen[(source, dest)] = _winner(compiled, source, dest)
    return chosen


def _winner(
    compiled: Sequence[_Compiled], source: str, dest: str
) -> tuple[str, ...]:
    hits = [item for item in compiled if source in item.src and dest in item.dest]
    if not hits:
        return ()
    winners = [
        item
        for item in hits
        if all(item is other or _narrower(item, other) for other in hits)
    ]
    if len(winners) == 1:
        return winners[0].rule.types
    shown = ", ".join(
        f"{item.rule.src_expression!r} -> {item.rule.dest_expression!r}" for item in hits
    )
    raise DatasetError(
        f"{source},{dest} matches {shown} with neither set inside the other"
    )


def _narrower(left: _Compiled, right: _Compiled) -> bool:
    return left.src <= right.src and left.dest <= right.dest and (
        left.src < right.src or left.dest < right.dest
    )
