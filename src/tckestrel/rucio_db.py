"""Read CMS Rucio file lists and root protocols with python-oracledb.

One connection per prepare. Submit opens its own connection for the
protocol row when a cell is stamped.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator

from tckestrel.replicas import ENV_KEYS, FileRecord, choose_disk_rse, excluded_rse

SCHEMA = "cms_rucio_prod"


class RucioDbError(RuntimeError):
    """The Rucio database could not be used."""

# cms_type is the RSE info flag (real / test / temp). rse_type TAPE is tape.
# Name parts Test, Temp, and Tape are the same roles when the flag is absent.
DISK_RSE_SQL = f"""
SELECT r.rse, r.rse_type, c.value
FROM {SCHEMA}.rses r
LEFT JOIN {SCHEMA}.rse_attr_map a
  ON a.rse_id = r.id AND a.key = 'pnn'
LEFT JOIN {SCHEMA}.rse_attr_map c
  ON c.rse_id = r.id AND c.key = 'cms_type'
WHERE (r.deleted = 0 OR r.deleted = '0')
  AND UPPER(r.rse_type) = 'DISK'
  AND (r.availability_read = 1 OR r.availability_read = '1')
  AND (a.value = :site OR r.rse = :site OR r.rse = :site || '_Disk')
  AND NOT REGEXP_LIKE(r.rse, '(^|_)(test|temp|tape)(_|$)', 'i')
  AND (c.value IS NULL OR LOWER(c.value) NOT IN ('test', 'temp', 'tape'))
"""

# Preferred root WAN read protocol, plus the LFN-to-PFN algorithm.
# read_wan is the priority; a smaller positive value is preferred.
ROOT_PROTOCOL_SQL = f"""
SELECT p.hostname, p.port, p.prefix, p.extended_attributes, a.value, p.read_wan
FROM {SCHEMA}.rse_protocols p
JOIN {SCHEMA}.rses r ON r.id = p.rse_id
LEFT JOIN {SCHEMA}.rse_attr_map a
  ON a.rse_id = r.id AND a.key = 'lfn2pfn_algorithm'
WHERE r.rse = :rse
  AND p.scheme = 'root'
  AND p.read_wan > 0
"""

# Available, locked files on one RSE. No dataset join and no sort: the caller
# stops pulling once the byte budget is filled, which closes this cursor.
# lock_cnt is the number of rule locks on this replica. Unlocked rows stay
# state A until the reaper deletes them. tier_re, when set, keeps LFNs whose
# path has that data-tier segment.
REPLICAS_SQL = f"""
SELECT rep.name, rep.bytes
FROM {SCHEMA}.replicas rep
WHERE rep.rse_id = (SELECT id FROM {SCHEMA}.rses WHERE rse = :rse)
  AND rep.state = 'A'
  AND rep.lock_cnt > 0
  AND rep.scope = 'cms'
  AND rep.bytes > 0
"""

RSE_ATTR_SQL = f"""
SELECT a.key, a.value
FROM {SCHEMA}.rse_attr_map a
JOIN {SCHEMA}.rses r ON r.id = a.rse_id
WHERE r.rse = :rse
"""


# Longest wait for one database round trip. A replica query can take minutes
# to return its first rows, so this only catches a dead session.
CALL_TIMEOUT_MS = 30 * 60 * 1000


def db_credentials() -> tuple[str, str, str]:
    """Return ``(user, password, dsn)`` from the process environment."""
    missing = [name for name in ENV_KEYS if not os.environ.get(name)]
    if missing:
        raise RucioDbError("missing database credentials: " + ", ".join(missing))
    user, password, dsn = (os.environ[name] for name in ENV_KEYS)
    return user, password, dsn


def connect_rucio() -> object:
    """Open one thin-mode Oracle session. The password is not part of the error."""
    user, password, dsn = db_credentials()
    try:
        import oracledb
    except ImportError as exc:
        raise RucioDbError(
            "oracledb is not installed"
        ) from exc
    try:
        connection = oracledb.connect(user=user, password=password, dsn=dsn)
        connection.call_timeout = CALL_TIMEOUT_MS
        return connection
    except Exception as exc:
        raise RucioDbError(f"database connection failed: {exc.__class__.__name__}: {exc}") from exc


class OracleCatalog:
    """Available file replicas on one RSE that a rule still locks."""

    def __init__(self, connection: object, progress: object | None = None) -> None:
        self.connection = connection
        self.progress = progress

    def _note(self, message: str) -> None:
        if self.progress is not None:
            self.progress(message)

    def disk_rse(self, cms_site: str) -> str:
        self._note(f"looking up the disk RSE for {cms_site}")
        cursor = self.connection.cursor()  # type: ignore[attr-defined]
        try:
            cursor.execute(DISK_RSE_SQL, {"site": cms_site})
            fetched = list(cursor.fetchall())
        except Exception as exc:
            raise RucioDbError(
                f"disk RSE query failed: {exc.__class__.__name__}: {exc}"
            ) from exc
        names = []
        for row in fetched:
            if not row or not row[0]:
                continue
            name = str(row[0])
            rse_type = str(row[1]) if len(row) > 1 and row[1] else ""
            info = str(row[2]) if len(row) > 2 and row[2] else ""
            if excluded_rse(name, rse_type, info):
                continue
            names.append(name)
        chosen = choose_disk_rse(cms_site, names)
        self._note(f"disk RSE for {cms_site} is {chosen}")
        return chosen

    def root_protocol(self, rse: str) -> dict[str, object]:
        """Preferred ``root`` WAN-read protocol. The algorithm must be ``cmstfc``."""
        self._note(f"looking up the root protocol for {rse}")
        cursor = self.connection.cursor()  # type: ignore[attr-defined]
        try:
            cursor.execute(ROOT_PROTOCOL_SQL, {"rse": rse})
            rows = list(cursor.fetchall())
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                close()
        if not rows:
            raise RucioDbError(f"no root WAN protocol for {rse}")
        chosen = min(rows, key=lambda row: int(row[5]))
        hostname, port, prefix, extended, algorithm, _priority = chosen
        name = "" if algorithm is None else str(algorithm)
        if name != "cmstfc":
            shown = name or "unset"
            raise RucioDbError(
                f"{rse} lfn2pfn_algorithm is {shown}; tckestrel supports cmstfc"
            )
        parsed: object = extended
        if isinstance(extended, str) and extended.strip():
            parsed = json.loads(extended)
        return {
            "scheme": "root",
            "hostname": str(hostname),
            "port": int(port),
            "prefix": "" if prefix is None else str(prefix),
            "extended_attributes": parsed,
        }

    def rse_attributes(self, rse: str) -> dict[str, str]:
        """``rse_attr_map`` rows for ``rse``. Keys are stored as written."""
        self._note(f"looking up RSE attributes for {rse}")
        cursor = self.connection.cursor()  # type: ignore[attr-defined]
        try:
            try:
                cursor.execute(RSE_ATTR_SQL, {"rse": rse})
                rows = list(cursor.fetchall())
            except Exception as exc:
                raise RucioDbError(
                    f"RSE attribute query failed: {exc.__class__.__name__}: {exc}"
                ) from exc
            found: dict[str, str] = {}
            for key, value in rows:
                if key is None:
                    continue
                found[str(key)] = "" if value is None else str(value)
            return found
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                close()

    def iter_files(self, rse: str, tier_re: str | None = None) -> Iterator[FileRecord]:
        self._note(f"sending the replica query for {rse}")
        cursor = self.connection.cursor()  # type: ignore[attr-defined]
        arraysize = getattr(cursor, "arraysize", None)
        batch = 1000 if arraysize is None else max(int(arraysize), 1000)
        if arraysize is not None:
            cursor.arraysize = batch
        seen: set[str] = set()
        chosen = 0
        total = 0
        sql = REPLICAS_SQL
        binds: dict[str, str] = {"rse": rse}
        if tier_re:
            sql = REPLICAS_SQL + "\n  AND REGEXP_LIKE(rep.name, :tier_re)"
            binds["tier_re"] = tier_re
        try:
            cursor.execute(sql, binds)
            self._note(f"replica query for {rse} is running")
            while True:
                rows = cursor.fetchmany(batch)
                if not rows:
                    self._note(f"replica query for {rse} finished: {chosen} files, {total} bytes")
                    break
                for name, nbytes in rows:
                    lfn = str(name).strip()
                    if not lfn or lfn in seen:
                        continue
                    size = int(nbytes)
                    if size <= 0:
                        continue
                    seen.add(lfn)
                    chosen += 1
                    total += size
                    yield FileRecord(lfn=lfn, size_bytes=size, rse=rse)
                self._note(f"{chosen} files, {total} bytes from {rse}")
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                close()
