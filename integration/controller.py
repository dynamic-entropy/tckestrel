"""The tckestrel command, with a stand-in for the Rucio database.

The catalog offers the files that the local XRootD server has. The loop
sleeps 5 s between passes instead of 60. Everything else is the real command.
"""

from __future__ import annotations

import sys

from tckestrel import cli, rucio_db, run
from tckestrel.replicas import FileRecord

FILES = 20
FILE_BYTES = 1024**3


class Connection:
    def close(self) -> None:
        return None


class Catalog:
    def __init__(self, connection: object, progress: object = None) -> None:
        return None

    def disk_rse(self, site: str) -> str:
        return f"{site}_Disk"

    def rse_attributes(self, rse: str) -> dict[str, str]:
        return {}

    def root_protocol(self, rse: str) -> dict[str, object]:
        return {
            "scheme": "root",
            "hostname": "localhost",
            "port": 1094,
            "prefix": "/",
            "extended_attributes": {
                "tfc_proto": "root",
                "tfc": [{"proto": "root", "path": "/+(.*)", "out": "$1"}],
            },
        }

    def iter_files(self, rse: str, tier_re: str | None = None):
        for index in range(FILES):
            yield FileRecord(
                lfn=f"/store/mc/PREMIX/f{index}.root", size_bytes=FILE_BYTES, rse=rse
            )


if __name__ == "__main__":
    rucio_db.connect_rucio = Connection
    rucio_db.OracleCatalog = Catalog
    run.RECONCILE_SLEEP_S = 5.0
    sys.exit(cli.main())
