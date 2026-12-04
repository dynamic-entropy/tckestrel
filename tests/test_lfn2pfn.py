import json

import pytest

from tckestrel.lfn2pfn import TfcBackend, cmstfc, root_pfn, tfc_lfn2pfn
from tckestrel.pfn import parse_root_pfn
from tckestrel.rucio_db import OracleCatalog, RucioDbError

CERN = {
    "scheme": "root",
    "hostname": "eoscms.cern.ch",
    "port": 1094,
    "prefix": "/eos/cms",
    "extended_attributes": None,
}
FNAL = {
    "scheme": "root",
    "hostname": "cmsdcadisk.fnal.gov",
    "port": 1094,
    "prefix": "/dcache/uscmsdisk",
    "extended_attributes": None,
}
GRIF = {
    "scheme": "srm",
    "hostname": "polgrid4.in2p3.fr",
    "port": 8446,
    "prefix": "/",
    "extended_attributes": {
        "tfc_proto": "srmv2",
        "web_service_path": "/srm/managerv2?SFN=",
        "tfc": [
            {
                "proto": "direct",
                "path": "/+(.*)",
                "out": "/dpm/in2p3.fr/home/cms/trivcat/$1",
            },
            {
                "proto": "srmv2",
                "chain": "direct",
                "path": "/+(.*)",
                "out": "srm://polgrid4.in2p3.fr:8446/srm/managerv2?SFN=/$1",
            },
        ],
    },
}


def test_tfc_chain_rewrites_before_the_outer_rule() -> None:
    lfn = "/store/some/path/file.root"
    path = tfc_lfn2pfn(lfn, GRIF["extended_attributes"]["tfc"], "srmv2")
    assert path == "srm://polgrid4.in2p3.fr:8446/srm/managerv2?SFN=/dpm/in2p3.fr/home/cms/trivcat/store/some/path/file.root"


def test_cmstfc_without_rules_is_the_lfn() -> None:
    assert cmstfc("/store/mc//file.root", CERN) == "/store/mc/file.root"


def test_root_pfn_joins_the_protocol_prefix() -> None:
    cern = parse_root_pfn(root_pfn("/store/mc/PREMIX/cern-fnal.root", CERN))
    assert cern.host == "eoscms.cern.ch"
    assert cern.port == 1094
    assert cern.path == "/eos/cms/store/mc/PREMIX/cern-fnal.root"
    fnal = parse_root_pfn(root_pfn("/store/mc/Run3/file.root", FNAL))
    assert fnal.host == "cmsdcadisk.fnal.gov"
    assert fnal.path == "/dcache/uscmsdisk/store/mc/Run3/file.root"


def test_full_root_url_from_a_rule_is_not_prefixed_again() -> None:
    proto = {
        "scheme": "root",
        "hostname": "eoscms.cern.ch",
        "port": 1094,
        "prefix": "/eos/cms",
        "extended_attributes": {
            "tfc_proto": "root",
            "tfc": [
                {
                    "proto": "root",
                    "path": "/store/temp/user/(.*)",
                    "out": "root://cmsio.cern.ch:1094//eos/cms/store/temp/user/$1",
                },
                {
                    "proto": "root",
                    "path": "/+(.*)",
                    "out": "root://eoscms.cern.ch:1094//eos/cms/$1",
                },
            ],
        },
    }
    temp = parse_root_pfn(root_pfn("/store/temp/user/a.root", proto))
    store = parse_root_pfn(root_pfn("/store/mc/a.root", proto))
    assert temp.host == "cmsio.cern.ch"
    assert temp.path == "/eos/cms/store/temp/user/a.root"
    assert store.host == "eoscms.cern.ch"
    assert store.path == "/eos/cms/store/mc/a.root"


def test_cmstfc_returns_a_rule_url_unchanged() -> None:
    assert cmstfc("/store/some/path/file.root", GRIF) == (
        "srm://polgrid4.in2p3.fr:8446/srm/managerv2?SFN=/dpm/in2p3.fr/home/cms/trivcat/store/some/path/file.root"
    )


class _Cursor:
    def __init__(self, source: object, conn: "_Conn") -> None:
        self.source = source
        self.conn = conn
        self.rows: list[tuple] = []

    def execute(self, sql: str, binds: dict | None = None) -> None:
        self.conn.sql.append(sql)
        self.conn.binds.append(binds)
        self.rows = self.source(sql, binds) if callable(self.source) else list(self.source)  # type: ignore[arg-type]

    def fetchall(self) -> list[tuple]:
        return self.rows


class _Conn:
    def __init__(self, source: object) -> None:
        self.source = source
        self.sql: list[str] = []
        self.binds: list[dict | None] = []

    def cursor(self) -> _Cursor:
        return _Cursor(self.source, self)


def test_root_protocol_uses_the_preferred_wan_read_and_requires_cmstfc() -> None:
    tfc = json.dumps({"tfc_proto": "root", "tfc": []})

    def source(sql: str, binds: dict | None) -> list[tuple]:
        assert binds == {"rse": "T2_CH_CERN"}
        assert "rse_protocols" in sql
        assert "lfn2pfn_algorithm" in sql
        return [
            ("other.cern.ch", 1095, "/other", None, "cmstfc", 2),
            ("eoscms.cern.ch", 1094, "/eos/cms", tfc, "cmstfc", 1),
        ]

    proto = OracleCatalog(_Conn(source)).root_protocol("T2_CH_CERN")
    assert proto["hostname"] == "eoscms.cern.ch"
    assert proto["port"] == 1094
    assert proto["prefix"] == "/eos/cms"
    assert proto["extended_attributes"]["tfc"] == []


def test_root_protocol_rejects_a_hash_rse() -> None:
    def source(sql: str, binds: dict | None) -> list[tuple]:
        return [("h.example", 1094, "/", None, "hash", 1)]

    with pytest.raises(RucioDbError, match="cmstfc"):
        OracleCatalog(_Conn(source)).root_protocol("T2_CH_CERN")


def test_tfc_backend_translates_each_lfn() -> None:
    catalog = OracleCatalog(
        _Conn(lambda sql, binds: [("eoscms.cern.ch", 1094, "/eos/cms", None, "cmstfc", 1)])
    )
    backend = TfcBackend(catalog)
    lfns = ["/store/mc/a.root", "/store/mc/b.root"]
    mapping = backend.lfns2pfns("T2_CH_CERN", lfns)
    assert parse_root_pfn(mapping[lfns[0]]).path == "/eos/cms/store/mc/a.root"
    assert parse_root_pfn(mapping[lfns[1]]).path == "/eos/cms/store/mc/b.root"
    again = backend.lfns2pfns("T2_CH_CERN", lfns)
    assert again == mapping
    assert len(catalog.connection.sql) == 1  # type: ignore[attr-defined]
