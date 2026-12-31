"""A local schedd and file catalog, so the whole controller runs on a laptop.

``condor_submit``, ``condor_q``, and ``condor_rm`` are real commands on
``PATH`` that share one JSON queue. Each can be told to fail or hang. The
tests use :class:`FakeSchedd`. By hand, with a campaign home:

    export TCKESTREL_HOME=/tmp/campaign
    uv run python tests/fake_schedd.py run
    uv run python tests/fake_schedd.py status
    uv run python tests/fake_schedd.py fault condor_q fail 3
    uv run python tests/fake_schedd.py hold T2_CH_CERN T1_US_FNAL
    uv run python tests/fake_schedd.py finish T2_CH_CERN T1_US_FNAL 3

Any argument that is not ``fault``, ``hold``, or ``finish`` goes to
``tckestrel``. The payload never runs, so achieved rates stay empty.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

TOOLS = ("condor_submit", "condor_q", "condor_rm")
# fail: exit 1 and do nothing. hang: do nothing and never return.
# fail-late, hang-late: do the work first, so the caller cannot tell.
MODES = ("fail", "hang", "fail-late", "hang-late")
HELD, IDLE, RUNNING, COMPLETED = 5, 1, 2, 4
# The one leave_in_queue rule this schedd understands: some exit codes or a
# short run, and for how many seconds.
LEAVE = re.compile(
    r"^leave_in_queue\s*= JobStatus == 4 && \((.*) \|\| RemoteWallClockTime < (\d+)\)"
    r" && time\(\) - CompletionDate < (\d+)$",
    re.M,
)


class FakeSchedd:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.bin = root / "bin"
        self.bin.mkdir(parents=True, exist_ok=True)
        for tool in TOOLS:
            path = self.bin / tool
            path.write_text(
                f'#!/bin/sh\n"{sys.executable}" "{Path(__file__).resolve()}" '
                f'--tool {tool} "{root}" "$@"\n',
                encoding="utf-8",
            )
            path.chmod(0o755)

    @contextmanager
    def state(self) -> Iterator[dict]:
        """The queue and the pending faults, under a lock. Saved on exit."""
        with (self.root / "lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            path = self.root / "schedd.json"
            data = (
                json.loads(path.read_text(encoding="utf-8"))
                if path.exists()
                else {"cluster": 100, "jobs": [], "faults": [], "calls": []}
            )
            yield data
            path.write_text(json.dumps(data), encoding="utf-8")

    def fault(self, tool: str, mode: str, times: int = 1, after: int = 0) -> None:
        """Break the next ``times`` calls of ``tool``, once ``after`` calls pass."""
        if tool not in TOOLS or mode not in MODES:
            raise ValueError(f"tool is one of {TOOLS} and mode one of {MODES}")
        with self.state() as data:
            data["faults"].append(
                {"tool": tool, "mode": mode, "times": times, "after": after}
            )

    def jobs(self) -> list[dict]:
        with self.state() as data:
            return list(data["jobs"])

    def calls(self, tool: str) -> int:
        with self.state() as data:
            return data["calls"].count(tool)

    def set_status(self, source: str, dest: str, status: int, reason: str = "") -> int:
        changed = 0
        with self.state() as data:
            for job in data["jobs"]:
                if (job["TckestrelSource"], job["TckestrelDest"]) == (source, dest):
                    job["JobStatus"] = status
                    job["EnteredCurrentStatus"] = int(time.time())
                    if reason:
                        job["HoldReason"] = reason
                    changed += 1
        return changed

    def finish(
        self,
        source: str,
        dest: str,
        code: int = 0,
        *,
        wall: float = 700.0,
        limit: int | None = None,
        host: str = "",
    ) -> int:
        """The link's live jobs end. They leave the queue unless told to stay."""
        ended = 0
        with self.state() as data:
            for job in data["jobs"]:
                if ended == limit:
                    break
                if (job["TckestrelSource"], job["TckestrelDest"]) != (source, dest):
                    continue
                if job["JobStatus"] == COMPLETED:
                    continue
                job["JobStatus"] = COMPLETED
                job["ExitCode"] = code
                job["CompletionDate"] = int(time.time())
                job["RemoteWallClockTime"] = wall
                job["LastRemoteHost"] = host or job.pop("RemoteHost", "undefined")
                ended += 1
            _drop_finished(data)
        return ended

    def age(self, seconds: int) -> None:
        """Pretend that everything happened to the jobs this much earlier."""
        with self.state() as data:
            for job in data["jobs"]:
                for key in ("JobStartDate", "CompletionDate", "EnteredCurrentStatus"):
                    if key in job:
                        job[key] -= seconds


def _drop_finished(data: dict) -> None:
    data["jobs"] = [
        job
        for job in data["jobs"]
        if job["JobStatus"] != COMPLETED
        or (
            (
                job["ExitCode"] in job["LeaveCodes"]
                or job["RemoteWallClockTime"] < job["LeaveWall"]
            )
            and time.time() - job["CompletionDate"] < job["LeaveSeconds"]
        )
    ]


def _submit(data: dict, args: list[str]) -> int:
    text = Path(args[-1]).read_text(encoding="utf-8")
    campaign = re.search(r'^\+TckestrelCampaign\s*= "(.*)"$', text, re.M)
    queue = re.search(r"^queue (.*) from (.*)$", text, re.M)
    assert campaign and queue
    leave = LEAVE.search(text)
    codes = re.findall(r"ExitCode =\?= (\d+)", leave.group(1)) if leave else []
    names = [name.strip() for name in queue.group(1).split(",")]
    rows = Path(queue.group(2)).read_text(encoding="utf-8").splitlines()
    data["cluster"] += 1
    for proc, line in enumerate(rows):
        row = dict(zip(names, line.split("\x1f"), strict=True))
        data["jobs"].append(
            {
                "ClusterId": data["cluster"],
                "ProcId": proc,
                "JobStatus": IDLE,
                "DESIRED_Sites": row["dest"],
                "TckestrelSource": row["source"],
                "TckestrelCampaign": campaign.group(1),
                "TckestrelDest": row["dest"],
                "TckestrelRunId": row["runid"],
                "TckestrelJobId": row["jobid"],
                "Iwd": row["idir"],
                "TckestrelRateGbps": row["rate"],
                "LeaveCodes": [int(code) for code in codes],
                "LeaveWall": int(leave.group(2)) if leave else 0,
                "LeaveSeconds": int(leave.group(3)) if leave else 0,
            }
        )
    print(f"{len(rows)} job(s) submitted to cluster {data['cluster']}.")
    return 0


def _select(data: dict, constraint: str) -> list[dict]:
    wanted = dict(re.findall(r'(\w+) == "([^"]*)"', constraint))
    return [
        job
        for job in data["jobs"]
        if all(job.get(key) == value for key, value in wanted.items())
    ]


def _query(data: dict, args: list[str]) -> int:
    attrs = args[args.index("-af:t") + 1 :]
    _drop_finished(data)
    for job in _select(data, args[args.index("-const") + 1]):
        print("\t".join(str(job.get(attr, "undefined")) for attr in attrs))
        # An Idle job matches a slot by the next query.
        if job["JobStatus"] == IDLE:
            job["JobStatus"] = RUNNING
            job["JobStartDate"] = int(time.time())
            job["RemoteHost"] = f"slot1@wn-{job['ClusterId']}-{job['ProcId']}.example"
    return 0


def _remove(data: dict, args: list[str]) -> int:
    if "-constraint" in args:
        found = _select(data, args[args.index("-constraint") + 1])
    else:
        ids = {arg for arg in args if re.fullmatch(r"\d+\.\d+", arg)}
        found = [j for j in data["jobs"] if f"{j['ClusterId']}.{j['ProcId']}" in ids]
    if not found:
        print("Couldn't find/remove all jobs matching constraint", file=sys.stderr)
        return 1
    for job in found:
        data["jobs"].remove(job)
        print(f"Job {job['ClusterId']}.{job['ProcId']} marked for removal")
    return 0


def _tool(tool: str, root: Path, args: list[str]) -> int:
    work = {"condor_submit": _submit, "condor_q": _query, "condor_rm": _remove}[tool]
    mode = ""
    code = 0
    with FakeSchedd(root).state() as data:
        data["calls"].append(tool)
        for fault in data["faults"]:
            if fault["tool"] != tool:
                continue
            if fault["after"] > 0:
                fault["after"] -= 1
            elif fault["times"] > 0:
                fault["times"] -= 1
                mode = fault["mode"]
                break
        if mode in ("", "fail-late", "hang-late"):
            code = work(data, args)
    sys.stdout.flush()
    if mode.startswith("hang"):
        time.sleep(3600)
    if mode.startswith("fail"):
        print("fake schedd: told to fail", file=sys.stderr)
        return 1
    return code


class FakeCatalog:
    """Every site has a disk with 100,000 files of 20 GB."""

    # Raise after this many files, as a dropped database session does.
    fail_after: int | None = None

    def __init__(self, connection: object, progress: object = None) -> None:
        return None

    def disk_rse(self, site: str) -> str:
        return f"{site}_Disk"

    def rse_attributes(self, rse: str) -> dict[str, str]:
        return {}

    def root_protocol(self, rse: str) -> dict[str, object]:
        return {
            "scheme": "root",
            "hostname": "fake.example",
            "port": 1094,
            "prefix": "/",
            "extended_attributes": {
                "tfc_proto": "root",
                "tfc": [{"proto": "root", "path": "/+(.*)", "out": "/eos/$1"}],
            },
        }

    def iter_files(self, rse: str, tier_re: str | None = None):
        from tckestrel.replicas import FileRecord

        for index in range(100_000):
            if self.fail_after is not None and index >= self.fail_after:
                raise RuntimeError("DPY-4011: the database closed the connection")
            yield FileRecord(
                lfn=f"/store/mc/{rse}/PREMIX/f{index}.root",
                size_bytes=20_000_000_000,
                rse=rse,
            )


class FakeConnection:
    def close(self) -> None:
        return None


def prepare_home(home: Path) -> None:
    """Put a stand-in payload and proxy where a submit looks for them."""
    from helpers import certificate
    from tckestrel.desired import open_campaign
    from tckestrel.payload import payload_arch, payload_path

    config = open_campaign()
    binary = payload_path(config, payload_arch(config), config.payload.xrdhover_version)
    if not binary.exists():
        binary.parent.mkdir(parents=True, exist_ok=True)
        binary.write_text("#!/bin/sh\n", encoding="utf-8")
        binary.chmod(0o755)
    proxy = home / "fake_proxy"
    proxy.write_text(certificate(), encoding="utf-8")
    proxy.chmod(0o600)
    os.environ["X509_USER_PROXY"] = str(proxy)


def main(argv: list[str]) -> int:
    if argv[:1] == ["--tool"]:
        return _tool(argv[1], Path(argv[2]), argv[3:])
    from tckestrel import cli, rucio_db, run
    from tckestrel.home import remember_home

    home = remember_home()
    schedd = FakeSchedd(home / "fake_schedd")
    if argv[:1] == ["fault"]:
        schedd.fault(argv[1], argv[2], int(argv[3]) if len(argv) > 3 else 1)
        return 0
    if argv[:1] == ["hold"]:
        print(schedd.set_status(argv[1], argv[2], HELD, "fake hold"), "held")
        return 0
    if argv[:1] == ["finish"]:
        code = int(argv[3]) if len(argv) > 3 else 0
        print(schedd.finish(argv[1], argv[2], code), "finished")
        return 0
    os.environ["PATH"] = f"{schedd.bin}{os.pathsep}{os.environ['PATH']}"
    rucio_db.connect_rucio = FakeConnection
    rucio_db.OracleCatalog = FakeCatalog
    run.RECONCILE_SLEEP_S = float(os.environ.get("FAKE_SLEEP_S", "5"))
    prepare_home(home)
    return cli.main(argv)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
