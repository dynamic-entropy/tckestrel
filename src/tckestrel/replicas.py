"""Shared replica and RSE selection types."""

from __future__ import annotations

from dataclasses import dataclass

ENV_KEYS = (
    "TCKESTREL_RUCIO_DB_USER",
    "TCKESTREL_RUCIO_DB_PASSWORD",
    "TCKESTREL_RUCIO_DB_DSN",
)


class ReplicaError(ValueError):
    """A disk RSE could not be chosen."""


@dataclass(frozen=True)
class FileRecord:
    lfn: str
    size_bytes: int
    rse: str


_EXCLUDED_RSE_ROLES = frozenset({"test", "temp", "tape"})


def excluded_rse(name: str, rse_type: str = "", info: str = "") -> bool:
    """True when the name, ``rse_type``, or RSE info marks test, temp, or tape.

    A name matches when ``test``, ``temp``, or ``tape`` is one of its ``_`` parts,
    so ``T2_CH_CERN_Temp`` and ``T2_CH_CERN_Test`` are excluded. ``rse_type`` of
    ``TAPE`` and an info value of ``test``, ``temp``, or ``tape`` are excluded too.
    """
    tokens = {part.lower() for part in name.replace("-", "_").split("_") if part}
    if tokens & _EXCLUDED_RSE_ROLES:
        return True
    if rse_type.strip().lower() in _EXCLUDED_RSE_ROLES:
        return True
    if info.strip().lower() in _EXCLUDED_RSE_ROLES:
        return True
    return False


def choose_disk_rse(site: str, rses: list[str]) -> str:
    """The site's one production disk RSE.

    After test, temp, and tape are removed, one RSE remains. Its name is the
    CMS site (``T2_CH_CERN``) or ``<site>_Disk`` (``T1_US_FNAL_Disk``). A site
    does not have both.
    """
    usable = [rse for rse in rses if not excluded_rse(rse)]
    if len(usable) == 1:
        return usable[0]
    if not usable:
        raise ReplicaError(f"no read-available disk RSE for {site}")
    names = ", ".join(sorted(usable))
    raise ReplicaError(f"multiple disk RSEs for {site}: {names}")