"""Stamp a shared job.json with this Condor proc's seed and job id.

One ``queue N`` transfers a single ``job.json``. The wrapper runs this on the
worker when ``TCKESTREL_INDEX`` is ``$(Process)``. ``seed`` is ``index + 1``.
``sinks.job_id`` is ``{run_id}__{index}``.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path


def stamp(path: Path, index: int) -> None:
    if index < 0:
        raise ValueError("proc index must be >= 0")
    doc = json.loads(path.read_text(encoding="utf-8"))
    run = str(doc["run_id"])
    doc["seed"] = index + 1
    sinks = doc.get("sinks")
    if not isinstance(sinks, dict):
        raise ValueError("job.json has no sinks object")
    sinks["job_id"] = f"{run}__{index}"
    path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    raw = os.environ.get("TCKESTREL_INDEX", "")
    if not raw.isdigit():
        print("tckestrel: TCKESTREL_INDEX must be an integer", file=sys.stderr)
        return 2
    path = Path(args[0] if args else "job.json")
    try:
        stamp(path, int(raw))
    except (OSError, json.JSONDecodeError, ValueError, KeyError) as exc:
        print(f"tckestrel: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
