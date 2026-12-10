"""Stamp a job.json with this Condor proc's seed and job id.

The wrapper runs this when ``TCKESTREL_INDEX`` is set. ``seed`` is ``index + 1``.
``metrics.job_id`` keeps a campaign token already in the file:
``{run_id}__{campaign}__{index}``. A file without that token stays
``{run_id}__{index}``. Duration is already in the file.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path


def _job_id(run: str, current: str, index: int) -> str:
    """Keep ``{run}__{campaign}`` and replace the trailing index."""
    prefix = f"{run}__"
    if current.startswith(prefix):
        head, sep, last = current[len(prefix) :].rpartition("__")
        if sep and head and last.isdigit():
            return f"{run}__{head}__{index}"
    return f"{run}__{index}"


def stamp(path: Path, index: int) -> None:
    if index < 0:
        raise ValueError("proc index must be >= 0")
    doc = json.loads(path.read_text(encoding="utf-8"))
    run = str(doc["run_id"])
    doc["seed"] = index + 1
    metrics = doc.get("metrics")
    if not isinstance(metrics, dict):
        raise ValueError("job.json has no metrics object")
    metrics["job_id"] = _job_id(run, str(metrics.get("job_id") or ""), index)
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
