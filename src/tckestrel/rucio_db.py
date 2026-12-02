"""Read CMS Rucio file lists with python-oracledb.

One connection per prepare. Submit and the loop do not import this module.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

from tckestrel.prepare import ENV_KEYS, FileRecord, PrepareError, choose_disk_rse

SCHEMA = "cms_rucio_prod"

DISK_RSE_SQL = f"""
SELECT r.rse
FROM {SCHEMA}.rses r
LEFT JOIN {SCHEMA}.rse_attr_map a
  ON a.rse_id = r.id AND a.key = 'pnn'
WHERE (r.deleted = 0 OR r.deleted = '0')
  AND r.rse_type = 'DISK'
  AND (r.availability_read = 1 OR r.availability_read = '1')
  AND (a.value = :site OR r.rse = :site OR r.rse = :site || '_Disk')
"""

# Complete dataset locks on the RSE, then the available file replicas in them.
# Bad replica states follow Rucio: B bad, L lost, S suspicious, T temporary.
FILES_SQL = f"""
SELECT rep.name, rep.bytes
FROM {SCHEMA}.dataset_locks d
JOIN {SCHEMA}.contents c
  ON c.scope = d.scope AND c.name = d.name AND c.child_type = 'F'
JOIN {SCHEMA}.replicas rep
  ON rep.scope = c.child_scope
 AND rep.name = c.child_name
 AND rep.rse_id = d.rse_id
WHERE d.rse_id = (SELECT id FROM {SCHEMA}.rses WHERE rse = :rse)
  AND d.state = 'O'
  AND d.bytes > 0
  AND d.length BETWEEN 1 AND 1000
  AND d.bytes / d.length > 100000000
  AND rep.state = 'A'
  AND rep.scope = 'cms'
  AND rep.bytes > 0
  AND NOT EXISTS (
        SELECT 1 FROM {SCHEMA}.bad_replicas b
        WHERE b.scope = rep.scope
          AND b.name = rep.name
          AND b.rse_id = rep.rse_id
          AND b.state IN ('B', 'L', 'S', 'T')
  )
ORDER BY rep.bytes DESC
"""


def db_credentials() -> tuple[str, str, str]:
    """Return ``(user, password, dsn)`` from the process environment."""
    missing = [name for name in ENV_KEYS if not os.environ.get(name)]
    if missing:
        raise PrepareError("missing database credentials: " + ", ".join(missing))
    user, password, dsn = (os.environ[name] for name in ENV_KEYS)
    return user, password, dsn


def connect_rucio() -> object:
    """Open one thin-mode Oracle session. The password is not part of the error."""
    user, password, dsn = db_credentials()
    try:
        import oracledb
    except ImportError as exc:
        raise PrepareError(
            "oracledb is not installed; install the prepare extra (uv sync --group prepare)"
        ) from exc
    try:
        return oracledb.connect(user=user, password=password, dsn=dsn)
    except Exception as exc:
        raise PrepareError(f"database connection failed: {exc.__class__.__name__}: {exc}") from exc


class OracleCatalog:
    """Dataset-lock file pool for one CMS Rucio database session."""

    def __init__(self, connection: object) -> None:
        self.connection = connection

    def disk_rse(self, cms_site: str) -> str:
        cursor = self.connection.cursor()  # type: ignore[attr-defined]
        cursor.execute(DISK_RSE_SQL, {"site": cms_site})
        names = [str(row[0]) for row in cursor.fetchall() if row and row[0]]
        return choose_disk_rse(cms_site, names)

    def iter_files(self, rse: str) -> Iterator[FileRecord]:
        cursor = self.connection.cursor()  # type: ignore[attr-defined]
        arraysize = getattr(cursor, "arraysize", None)
        if arraysize is not None:
            cursor.arraysize = max(int(arraysize), 1000)
        cursor.execute(FILES_SQL, {"rse": rse})
        seen: set[str] = set()
        for name, nbytes in cursor:
            lfn = str(name).strip()
            if not lfn or lfn in seen:
                continue
            size = int(nbytes)
            if size <= 0:
                continue
            seen.add(lfn)
            yield FileRecord(lfn=lfn, size_bytes=size, rse=rse)
