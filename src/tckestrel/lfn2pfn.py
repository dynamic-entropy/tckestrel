"""CMS LFN to PFN translation.

The matcher is the ``cmstfc`` algorithm from CMSRucioPolicy. Protocol
hostname, port, prefix, and the TFC rules come from the Rucio database.
"""

from __future__ import annotations

import json
import re
from typing import Any

from tckestrel.pfn import bare_lfn

MAX_CHAIN_DEPTH = 5


def tfc_lfn2pfn(lfn: str, tfc: list[dict[str, Any]], proto: str, depth: int = 0) -> str:
    """Apply one protocol's TFC rules, following ``chain`` up to five deep."""
    if depth > MAX_CHAIN_DEPTH:
        raise ValueError(f"TFC chain exceeded {MAX_CHAIN_DEPTH} for {lfn}")
    for rule in tfc:
        if rule.get("proto") != proto:
            continue
        current = lfn
        if "chain" in rule:
            current = tfc_lfn2pfn(lfn, tfc, str(rule["chain"]), depth + 1)
        match = re.compile(str(rule["path"]))
        if match.match(current):
            return match.sub(str(rule["out"]).replace("$", "\\"), current)
    if depth > 0:
        return lfn
    raise ValueError(f"no TFC rule for proto {proto} matches {lfn}")


def _extended(proto_attrs: dict[str, Any]) -> dict[str, Any] | None:
    raw = proto_attrs.get("extended_attributes")
    if raw is None or raw == "":
        return None
    if isinstance(raw, str):
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    if isinstance(raw, dict):
        return raw
    return None


def cmstfc(name: str, proto_attrs: dict[str, Any]) -> str:
    """Return the algorithm result: a path, or a URL when a rule emits one."""
    extended = _extended(proto_attrs)
    if extended is not None and "tfc" in extended:
        pfn = tfc_lfn2pfn(name, list(extended["tfc"]), str(extended["tfc_proto"]))
        if re.match(r"^\w+://", pfn):
            return pfn
        proto_pfn = (
            f"{proto_attrs['scheme']}://{proto_attrs['hostname']}:{proto_attrs['port']}"
        )
        web = extended.get("web_service_path")
        if web:
            proto_pfn += str(web)
        proto_pfn += str(proto_attrs.get("prefix") or "")
        path = pfn.replace(proto_pfn, "")
        if proto_attrs.get("scheme") != "root":
            path = re.sub("/+", "/", path)
        return path
    path = "/" + name
    return re.sub("/+", "/", path)


def root_pfn(name: str, proto_attrs: dict[str, Any]) -> str:
    """``root://host:port`` plus prefix and the ``cmstfc`` path."""
    translated = cmstfc(bare_lfn(name), proto_attrs)
    if re.match(r"^\w+://", translated):
        if not translated.startswith("root://"):
            raise ValueError(f"lfn2pfn returned a non-root URL: {translated}")
        return translated
    prefix = str(proto_attrs.get("prefix") or "/")
    if not prefix.startswith("/"):
        prefix = "/" + prefix
    if not prefix.endswith("/"):
        prefix += "/"
    return (
        f"root://{proto_attrs['hostname']}:{proto_attrs['port']}{prefix}{translated}"
    )


class TfcBackend:
    """Translate LFNs with the RSE's cached root protocol."""

    def __init__(self, catalog: Any) -> None:
        self.catalog = catalog
        self._protocols: dict[str, dict[str, Any]] = {}

    def lfns2pfns(self, rse: str, lfns: list[str]) -> dict[str, str]:
        proto = self._protocols.get(rse)
        if proto is None:
            proto = self.catalog.root_protocol(rse)
            self._protocols[rse] = proto
        return {lfn: root_pfn(lfn, proto) for lfn in lfns}
