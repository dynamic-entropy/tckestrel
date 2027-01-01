"""A campaign on a real pool: real submits, real jobs, real reads.

Run with ``integration/run.sh``. Each test has its own campaign and home. The
queue is read with ``condor_q`` and not through tckestrel, so a wrong query in
the controller cannot hide itself.
"""

from __future__ import annotations

import json
import os
import platform
import re
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import yaml

from tckestrel.prom_read import parse_prom_text

CONTROLLER = Path(__file__).with_name("controller.py")
XROOTD_LOG = Path("/var/log/xrootd/xrootd.log")
CAMPAIGNS = Path.home() / "campaigns"
SOURCE = "T2_CH_CERN"
FNAL = "T1_US_FNAL"
KIT = "T1_DE_KIT"
IDLE, RUNNING, COMPLETED = 1, 2, 4


def _output(*command: str) -> str:
    return subprocess.run(command, check=True, capture_output=True, text=True).stdout


@pytest.fixture(scope="session")
def proxy() -> Path:
    """A self-signed certificate. The storage server asks for none."""
    path = Path.home() / "x509up"
    _output(
        *"openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=tck".split(),
        "-keyout", f"{path}.key", "-out", f"{path}.crt",
    )
    path.touch(mode=0o600)
    path.write_text(
        Path(f"{path}.crt").read_text() + Path(f"{path}.key").read_text()
    )
    return path


class Campaign:
    def __init__(self, name: str, proxy: Path) -> None:
        self.name = name
        self.home = CAMPAIGNS / name
        self.prom = self.home / "prom"
        self.log = self.home / "controller.log"
        self.prom.mkdir(parents=True)
        self.env = {
            **os.environ,
            "TCKESTREL_HOME": str(self.home),
            "X509_USER_PROXY": str(proxy),
        }
        self.process: subprocess.Popen[bytes] | None = None

    def write(
        self, links: dict[str, float], *, job_rate: float = 0.01,
        duration_s: int = 600, state: str = "running", **payload: str,
    ) -> None:
        """Set the home files. ``links`` is the Gbps to each dest from CERN."""
        binary = shutil.which("xrdhover")
        assert binary is not None
        version = _output(binary, "version").split()[1]
        machine = platform.machine()
        arch = {"x86_64": "linux-amd64", "aarch64": "linux-aarch64"}[machine]
        vendor = self.home / "vendor" / "xrdhover" / version / arch
        vendor.mkdir(parents=True, exist_ok=True)
        if not (vendor / "xrdhover").exists():
            shutil.copy2(binary, vendor / "xrdhover")
        (self.home / "matrix.csv").write_text(
            f"source,{','.join(links)}\n"
            f"{SOURCE},{','.join(str(rate) for rate in links.values())}\n"
        )
        controller = {
            "campaign_id": self.name,
            "matrix": "matrix.csv",
            "state": state,
            "reason": "integration test",
            "plan": {
                "duration_s": duration_s,
                "target_rate_gbps": job_rate,
                "read_size_bytes": 1_000_000,
                "max_session_bytes": 10_000_000,
            },
            "payload": {"xrdhover_version": version, **payload},
            "submit": {
                "prom_path": f"{self.prom}/",
                "snapshot_interval_s": 5,
                # Names a collector, as production does.
                "condor_pool": _output("condor_config_val", "COLLECTOR_HOST").strip(),
                "keep_claim_idle_s": 0,
                "requirements": {"arch": machine, "memory_mb": 512, "disk_mb": 100},
            },
        }
        (self.home / "controller.yaml").write_text(yaml.safe_dump(controller))

    def start(self) -> None:
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(
                [sys.executable, str(CONTROLLER), "run"],
                env=self.env, stdout=log, stderr=log,
            )

    def stop(self) -> int:
        """SIGTERM, as systemd sends it. Returns the exit code."""
        assert self.process is not None
        self.process.send_signal(signal.SIGTERM)
        code = self.process.wait(timeout=60)
        self.process = None
        return code

    def command(self, *args: str) -> str:
        return subprocess.run(
            [sys.executable, str(CONTROLLER), *args],
            env=self.env, check=True, capture_output=True, text=True,
        ).stdout

    def _ads(self, tool: str) -> list[dict]:
        text = _output(
            tool, "-constraint", f'TckestrelCampaign == "{self.name}"', "-json"
        )
        return json.loads(text) if text.strip() else []

    def queue(self, *status: int) -> list[dict]:
        return [
            ad for ad in self._ads("condor_q") if not status or ad["JobStatus"] in status
        ]

    def history(self) -> list[dict]:
        return self._ads("condor_history")

    def rates(self, job: dict) -> dict | None:
        """What the job last reported through condor_chirp."""
        path = self.prom / f"xrdhover_{job['TckestrelJobId']}.prom"
        return parse_prom_text(path.read_text()) if path.is_file() else None

    def wait(self, what: str, check: Callable[[], object], timeout_s: float = 120) -> object:
        """Poll until ``check`` returns something true, and return that."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if self.process is not None and self.process.poll() is not None:
                pytest.fail(f"the controller exited {self.process.returncode}\n{self.tail()}")
            found = check()
            if found:
                return found
            time.sleep(1)
        jobs = [
            {
                key: ad.get(key)
                for key in ("ClusterId", "ProcId", "JobStatus", "ExitCode", "HoldReason", "Iwd")
            }
            for ad in self.queue()
        ]
        pytest.fail(f"no {what} after {timeout_s} s\nqueue: {jobs}\n{self.tail()}")

    def wait_running(self, count: int) -> list[dict]:
        def check() -> list[dict] | None:
            jobs = self.queue(RUNNING)
            return jobs if len(jobs) == count else None

        return self.wait(f"{count} running jobs", check)  # type: ignore[return-value]

    def tail(self) -> str:
        return "\n".join(self.log.read_text().splitlines()[-40:])


@pytest.fixture
def campaign(request: pytest.FixtureRequest, proxy: Path) -> Iterator[Campaign]:
    made = Campaign(request.node.name.removeprefix("test_").replace("_", "-"), proxy)
    yield made
    if made.process is not None:
        made.process.kill()
        made.process.wait()
    subprocess.run(
        ["condor_rm", "-constraint", f'TckestrelCampaign == "{made.name}"'],
        capture_output=True, check=False,
    )


def _ids(jobs: list[dict]) -> set[tuple[int, int]]:
    return {(job["ClusterId"], job["ProcId"]) for job in jobs}


def test_links_hold_their_rate(campaign: Campaign) -> None:
    campaign.write({FNAL: 0.02, KIT: 0.01})
    campaign.start()
    jobs = campaign.wait_running(3)

    assert sorted(job["TckestrelDest"] for job in jobs) == [KIT, FNAL, FNAL]
    for job in jobs:
        # The slot the job is in, and not the one it asked for.
        assert job["MachineAttrGLIDEIN_CMSSite0"] == job["TckestrelDest"]

    def settled() -> bool:
        # The mean since the start is within 15 % of 10 Mbps in every job.
        rates = [campaign.rates(job) for job in jobs]
        return all(
            rate is not None
            and rate["chirp_bytes_total"] > 30_000_000
            and abs(rate["chirp_achieved_rate"] - 1_250_000) < 190_000
            for rate in rates
        )

    campaign.wait("job at its rate", settled)
    for job in jobs:
        rate = campaign.rates(job)
        assert rate is not None
        assert rate["chirp_target_rate"] == 1_250_000
        assert rate["chirp_sessions_ok"] > 0
        assert rate["chirp_sessions_fail"] == rate["chirp_errors_total"] == 0
    assert _ids(campaign.queue()) == _ids(jobs)

    status = [line.split() for line in campaign.command("status").splitlines()]
    links = {row[1]: row for row in status if row and row[0] == SOURCE}
    for dest, target in ((FNAL, 0.02), (KIT, 0.01)):
        assert float(links[dest][2]) == target
        assert float(links[dest][3]) == pytest.approx(target, rel=0.2)


def test_a_job_opens_its_files_in_order(campaign: Campaign) -> None:
    """The achieved rate is right even when a job skips most of its list."""
    start = XROOTD_LOG.stat().st_size
    # One new file every 1.6 s, so an open always waits for the rate limit.
    campaign.write({FNAL: 0.05}, job_rate=0.05, duration_s=2400)
    campaign.start()
    (job,) = campaign.wait_running(1)
    files = [
        Path(line).name
        for line in (Path(job["Iwd"]) / "files_0.txt").read_text().splitlines()
        if line and not line.startswith("#")
    ]
    assert len(files) > 10

    def opened() -> list[str] | None:
        with XROOTD_LOG.open() as log:
            log.seek(start)
            found = re.findall(r" (\S+) Xrootd_Protocol: open \S+ (\S+)", log.read())
        # The last client to connect. A job of an earlier test may still be closing.
        names = [Path(path).name for client, path in found if client == found[-1][0]]
        return names if len(names) > len(files) else None

    names = campaign.wait("job past the end of its list", opened)
    assert names[: len(files) + 1] == [*files, files[0]]  # type: ignore[index]


def test_finished_job_is_replaced(campaign: Campaign) -> None:
    # Longer than the 90 s under which a finished job counts as a failure.
    campaign.write({FNAL: 0.01}, duration_s=100)
    campaign.start()
    (first,) = campaign.wait_running(1)

    def replaced() -> list[dict] | None:
        return [job for job in campaign.queue(RUNNING) if _ids([job]) != _ids([first])]

    (second,) = campaign.wait("replacement job", replaced, timeout_s=240)  # type: ignore[misc]
    assert second["TckestrelJobId"] == first["TckestrelJobId"]
    assert second["Iwd"] != first["Iwd"]

    (done,) = [job for job in campaign.history() if _ids([job]) == _ids([first])]
    assert done["ExitCode"] == 0
    logs = Path(first["Iwd"]) / "logs"
    stem = f"{first['ClusterId']}.{first['ProcId']}"
    assert "LD_LIBRARY_PATH from /cvmfs/cms.cern.ch/el9_" in (logs / f"{stem}.err").read_text()
    # 100 s at 1.25 MB/s, in the summary on stdout.
    summary = (logs / f"{stem}.out").read_text()
    (moved,) = re.findall(r"^bytes: .*\((\d+)\)$", summary, re.M)
    assert int(moved) == pytest.approx(125_000_000, rel=0.15)
    assert re.search(r"^sessions: +[1-9]\d* ok / 0 fail$", summary, re.M)


def test_edit_replaces_and_removes_jobs(campaign: Campaign) -> None:
    campaign.write({FNAL: 0.02, KIT: 0.01})
    campaign.start()
    before = campaign.wait_running(3)

    campaign.write({FNAL: 0.02}, job_rate=0.02)

    def edited() -> list[dict] | None:
        jobs = campaign.queue(IDLE, RUNNING)
        done = len(jobs) == 1 and jobs[0]["JobStatus"] == RUNNING
        return jobs if done and not _ids(jobs) & _ids(before) else None

    (job,) = campaign.wait("edited campaign", edited)  # type: ignore[misc]
    assert job["TckestrelDest"] == FNAL
    assert job["TckestrelRateGbps"] == 0.02


def test_restart_keeps_jobs_and_stop_removes_them(campaign: Campaign) -> None:
    campaign.write({FNAL: 0.02})
    campaign.start()
    before = _ids(campaign.wait_running(2))
    assert campaign.stop() == 0
    assert _ids(campaign.queue(RUNNING)) == before

    passes = campaign.log.read_text().count("metrics ")
    campaign.start()
    campaign.wait(
        "two passes after the restart",
        lambda: campaign.log.read_text().count("metrics ") >= passes + 4,
    )
    assert _ids(campaign.queue()) == before

    campaign.write({FNAL: 0.02}, state="stopped")
    campaign.wait("empty queue", lambda: not campaign.queue())


def test_setup_failure_is_seen_and_waits(campaign: Campaign) -> None:
    campaign.write({FNAL: 0.01}, cmssw="CMSSW_0_0_0")
    campaign.start()
    campaign.wait(
        "wait after setup failures",
        lambda: "reason=setup-wait" in campaign.log.read_text(),
    )
    # leave_in_queue kept every failed job, and no fourth one was submitted.
    jobs = campaign.queue()
    assert [job["JobStatus"] for job in jobs] == [COMPLETED] * 3
    assert [job["ExitCode"] for job in jobs] == [2] * 3
