"""Record what the real tckestrel control loop does in each failure scenario.

    python traces.py --tckestrel ../tckestrel            # rewrite docs/data
    python traces.py --tckestrel ../tckestrel --check    # fail when it differs

``run_tick`` and ``LiveConfig`` are imported from the checkout. Only the
scheduler is simulated: ``Schedd`` below keeps a list of jobs and decides which
ones start, finish, or fail. The log lines and decisions are tckestrel's own.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import io
import json
import logging
import sys
import tempfile
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "docs" / "data"
T0 = 1_800_000_000.0
CAMPAIGN = "demo"
SRC, DST = "T2_CH_CERN", "T1_US_FNAL"


class Schedd:
    """A queue in memory. ``start`` picks a worker for each Idle job."""

    def __init__(self, prom: Path) -> None:
        self.prom = prom
        self.jobs: list = []
        self.cluster = 100
        self.now = T0
        self.lose_reply = False
        self.submitted: list[int] = []
        self.removed: list[int] = []

    def submit_many(self, specs):
        from tckestrel.scheduler import JobRecord, SchedulerTimeout, SubmitResult

        out = []
        self.cluster += 1
        for proc, spec in enumerate(specs):
            job = JobRecord(
                id=f"{self.cluster}.{proc}", status="Idle", dest=spec.dest,
                source=spec.source, campaign_id=spec.campaign_id, run_id=spec.run_id,
                job_id=spec.job_id, rate_gbps=spec.rate_gbps, status_date=int(self.now),
            )
            self.jobs.append(job)
            self.submitted.append(spec.proc_index)
            out.append(SubmitResult(job.id))
        if self.lose_reply:
            self.lose_reply = False
            raise SchedulerTimeout("condor_submit did not finish in 900 s and was stopped")
        return out

    def query(self, campaign_id, source=None, dest=None):
        # A failed job stays listed for 15 minutes, as leave_in_queue asks.
        self.jobs = [
            j for j in self.jobs
            if j.status != "Completed" or self.now - j.completion_date < 900
        ]
        return list(self.jobs)

    def remove_jobs(self, ids):
        from tckestrel.controller import parse_job_index

        gone = [j for j in self.jobs if j.id in ids]
        self.removed += [parse_job_index(j) for j in gone]
        self.jobs = [j for j in self.jobs if j.id not in ids]
        return len(gone)

    # What the scenarios do to the queue.

    def _swap(self, index, **fields):
        from tckestrel.controller import parse_job_index

        for at, job in enumerate(self.jobs):
            if parse_job_index(job) == index and job.status in ("Idle", "Running"):
                self.jobs[at] = replace(job, **fields)
                return self.jobs[at]
        raise AssertionError(f"no live job at index {index}")

    def start(self, indexes, ago=0.0, hosts=None):
        for at, index in enumerate(indexes):
            host = hosts[at] if hosts else f"wn{index + 1:02d}"
            self._swap(index, status="Running", job_start_date=int(self.now - ago),
                       status_date=int(self.now - ago), remote_host=f"slot1@{host}")

    def report(self, indexes, gbps):
        for index in indexes:
            job = self._swap(index, status="Running")
            rate = gbps * 1e9 / 8
            (self.prom / f"xrdhover_{job.job_id}.prom").write_text(
                f"xrdhover_achieved_rate_bytes {rate}\n"
                f"xrdhover_bytes_read_total {int(rate * 600)}\n"
                'xrdhover_sessions_total{result="ok"} 90\n'
            )

    def fail(self, index, code, wall, host=None):
        job = self._swap(index, status="Completed", exit_code=code, remote_wall_s=wall,
                         completion_date=int(self.now))
        if host or not job.remote_host:
            host = host or f"wn{index + 1:02d}"
            self.jobs = [replace(j, remote_host=f"slot1@{host}") if j.id == job.id else j
                         for j in self.jobs]

    def finish(self, index):
        job = self._swap(index)
        self.jobs = [j for j in self.jobs if j.id != job.id]


class Recorder:
    def __init__(self, tmp: Path, rate=0.6, job_rate=0.1) -> None:
        from tckestrel.controller import LoopState

        self.home = tmp
        prom = tmp / "prom"
        prom.mkdir(parents=True)
        self.schedd = Schedd(prom)
        self.state = LoopState(started_at=T0)
        self.config = SimpleNamespace(
            campaign_id=CAMPAIGN, submit=SimpleNamespace(prom_path=str(prom)))
        self.cells = [self.cell(rate, job_rate)]
        self.frames: list[dict] = []

    @staticmethod
    def cell(rate, job_rate):
        from tckestrel.plan import PlannedCell, assigned_rates

        rates = assigned_rates(rate, target_rate_gbps=job_rate, rate_sets=None)
        return PlannedCell(
            source=SRC, dest=DST, rate_gbps=rate, n_jobs=len(rates),
            job_rate_gbps=rates[0], job_rates=rates, rse=None, n_files=None,
            shortfall=None, base_duration_s=8000)

    def submit_one(self, source, dest, index):
        from tckestrel.scheduler import JobSpec, scoped_job_id

        run_id = f"{source}__{dest}"
        return JobSpec(
            executable=Path("run_xrdhover.sh"), job_dir=self.home, dest=dest, source=source,
            campaign_id=CAMPAIGN, run_id=run_id, job_id=scoped_job_id(run_id, CAMPAIGN, index),
            rate_gbps=self.cells[0].rate_at(index), proc_index=index)

    def slots(self):
        from tckestrel.controller import parse_job_index

        by_index: dict[int, dict] = {}
        for job in self.schedd.query(CAMPAIGN):
            index = parse_job_index(job)
            if job.status == "Completed":
                # A live job for the same index is the one to show.
                by_index.setdefault(index, {"s": "failed", "exit": job.exit_code})
            else:
                by_index[index] = {"s": job.status.lower(), "id": job.id}
                if job.remote_host:
                    by_index[index]["host"] = job.remote_host.split("@")[1]
        size = max([self.cells[0].n_jobs, *[i + 1 for i in by_index]])
        return [by_index.get(i, {"s": "empty"}) for i in range(size)]

    def tick(self, title, text, *, at, log_only=None):
        """Run one pass at ``at`` seconds and keep what it saw and did."""
        from tckestrel.controller import format_tick
        from tckestrel.run import run_tick

        sched = self.schedd
        sched.now = T0 + at
        sched.submitted, sched.removed = [], []
        seen = self.slots()
        failed = ""
        with captured() as lines:
            try:
                tick = run_tick(self.config, self.cells, sched, self.state, sched.now,
                                self.submit_one)
                lines += [" ".join(line.split()) for line in format_tick(tick.actions).splitlines()]
                action = tick.actions[0]
            except Exception as exc:  # the loop logs it and tries again
                failed, action = str(exc), None
                lines.append(f"pass failed (1 in a row), next try in 60 s: {exc}")
        self.frames.append({
            "t": at, "title": title, "text": text, "seen": seen, "after": self.slots(),
            "submit": list(sched.submitted), "remove": list(sched.removed),
            "reason": action.reason if action else "pass failed",
            "target": self.cells[0].rate_gbps,
            "achieved": round(action.achieved_gbps, 3) if action else None,
            "log": lines, "failed": failed,
        })
        return self.frames[-1]

    def steady(self, ago=3000.0, gbps=0.1):
        """Fill the link and let every job run, without recording it."""
        from tckestrel.run import run_tick

        run_tick(self.config, self.cells, self.schedd, self.state, T0, self.submit_one)
        everyone = range(self.cells[0].n_jobs)
        self.schedd.start(everyone, ago=ago)
        self.schedd.report(everyone, gbps)


@contextlib.contextmanager
def captured():
    lines: list[str] = []

    class Keep(logging.Handler):
        def emit(self, record):
            text = record.getMessage()
            if "stale prom file" not in text:
                lines.append(text)

    logger, handler = logging.getLogger("tckestrel"), Keep()
    level, logger.propagate = logger.level, False
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        yield lines
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)


def expect(frame, **fields):
    for key, value in fields.items():
        assert frame[key] == value, (frame["title"], key, frame[key], value)


# --- Scenarios. Each ``expect`` pins the claim that the text beside it makes. ---


def slow_link(r):
    r.steady()
    expect(r.tick("On target", "Six jobs hold 0.1 Gbps each. Every slot is taken, so the pass does nothing.",
                  at=60), reason="hold", submit=[], achieved=0.6)
    r.schedd.report(range(6), 0.06)
    expect(r.tick("The source slows down", "Each job now reads 0.06 Gbps. The link delivers 0.36 of its planned 0.6 Gbps.",
                  at=120), reason="hold", submit=[], achieved=0.36)
    expect(r.tick("Still six jobs", "The controller reports the gap and keeps the planned job count. Extra jobs would put more load on a source that is already struggling, and would overshoot once it recovers.",
                  at=180), reason="hold", submit=[], remove=[])
    r.schedd.report(range(6), 0.1)
    expect(r.tick("The source recovers", "The same six jobs return to plan. There is no surplus to remove.",
                  at=240), reason="hold", submit=[], achieved=0.6)


def restart(r):
    from tckestrel.controller import LoopState

    r.steady()
    expect(r.tick("Steady", "All six slots have a running job.", at=60), reason="hold", submit=[])
    r.schedd.finish(2)
    r.state = LoopState(started_at=T0 + 600)
    frame = r.tick("The controller comes back", "It was down for nine minutes and its state file is gone. Job 2 finished in the meantime. The other five never noticed, because they don’t depend on the controller to run.",
                   at=600)
    expect(frame, reason="replenish", submit=[2], remove=[])
    r.schedd.start([2])
    expect(r.tick("Repaired", "The queue showed which five slots were taken, so only slot 2 was refilled. Nothing ran twice.",
                  at=660), reason="hold", submit=[])


def lost_reply(r):
    r.schedd.lose_reply = True
    frame = r.tick("The submit hangs", "The controller submits six jobs. HTCondor accepts them, but the command never returns, so it’s stopped after 15 minutes. The controller can’t tell whether the jobs landed.",
                   at=0)
    assert frame["failed"] and frame["submit"] == [0, 1, 2, 3, 4, 5]
    assert not r.state.next_index  # nothing was recorded as submitted
    expect(r.tick("Ask again", "The controller didn’t guess or retry the command. The next pass reads the queue, finds all six jobs and submits nothing.",
                  at=960), reason="hold", submit=[])
    r.schedd.start(range(6))
    r.schedd.report(range(6), 0.1)
    expect(r.tick("Running", "There are six slots and six jobs, with no duplicates.", at=1020), reason="hold", submit=[], achieved=0.6)


def bad_worker(r):
    r.steady(ago=300)
    expect(r.tick("Steady", "Six jobs run on six workers.", at=60), reason="hold")
    for index in (1, 4):
        r.schedd.finish(index)
    frame = r.tick("Two slots open up", "Two jobs reached the end of their run. The pass refills both slots.", at=120)
    expect(frame, reason="replenish", submit=[1, 4])
    for index in (1, 4):
        r.schedd.fail(index, 127, 8, host="wn77")
    frame = r.tick("Both land on a broken worker", "Worker wn77 can’t load a library. Both jobs exit within seconds. That is two failures on one worker while four other workers are healthy, so the link stays open and the slots are retried.",
                   at=180)
    expect(frame, reason="replenish", submit=[1, 4])
    r.schedd.start([1, 4], hosts=["wn12", "wn15"])
    r.schedd.report([1, 4], 0.1)
    expect(r.tick("Placed elsewhere", "The replacements matched healthy workers. One bad machine didn’t stop the link.", at=240),
           reason="hold", submit=[], achieved=0.6)


def broken_link(r):
    frame = r.tick("Fill the link", "The plan asks for six jobs, and the queue is empty.", at=0)
    expect(frame, reason="replenish", submit=[0, 1, 2, 3, 4, 5])
    for index in range(5):
        r.schedd.fail(index, 2, 6)
    frame = r.tick("Setup fails everywhere", "Five jobs fail on five different workers and none is running. This points to the payload or the site, so the link stops. The job that was still idle is removed.",
                   at=60)
    expect(frame, reason="setup", submit=[], remove=[5])
    expect(r.tick("Stopped", "Other links carry on. This one gets no new jobs for 15 minutes.", at=480),
           reason="setup", submit=[])
    frame = r.tick("Send three probes", "The wait is over. Three jobs test the link instead of all six.", at=960)
    assert frame["reason"] == "setup-probe" and len(frame["submit"]) == 3, frame
    probes = frame["submit"]
    r.schedd.now = T0 + 960
    r.schedd.start(probes)
    frame = r.tick("Not proven yet", "The probes are running. They have to survive 90 seconds before they count as healthy.", at=1020)
    expect(frame, reason="setup-probe", submit=[])
    r.schedd.report(probes, 0.1)
    frame = r.tick("Open again", "A probe got past its setup, so the link reopens and the missing slots are filled.", at=1080)
    expect(frame, reason="replenish")
    assert sorted(probes + frame["submit"]) == list(range(6)), frame


def unreadable(r):
    r.steady(ago=900)
    expect(r.tick("Steady", "All six jobs are reading.", at=60), reason="hold")
    r.schedd.fail(3, 3, 700)
    frame = r.tick("One job gives up", "Job 3 read nothing for ten minutes. It had already been backing off between attempts. It exits with code 3, and the controller leaves that slot empty for now.",
                   at=120)
    expect(frame, reason="no-reads", submit=[])
    expect(r.tick("Waiting", "Replacing it at once would send the same file list to the same failing source.", at=540),
           reason="no-reads", submit=[])
    frame = r.tick("Try the slot again", "After 15 minutes the slot is open again and gets one fresh job.", at=1080)
    expect(frame, reason="replenish", submit=[3])
    r.schedd.start([3])
    r.schedd.report([3], 0.1)
    expect(r.tick("Recovered", "The source is readable again and the link is back on plan.", at=1140), reason="hold", achieved=0.6)


def live_edit(r):
    import tckestrel.desired as desired

    stamps = iter(["2027-01-01T120000Z", "2027-01-01T120400Z"])
    desired.utc_stamp = lambda now=None: next(stamps)
    home = r.home
    controller, matrix = home / "controller.yaml", home / "matrix.csv"
    controller.write_text(
        "campaign_id: demo\nmatrix: matrix.csv\nplan:\n  duration_s: 8000\n"
        f"  target_rate_gbps: 0.1\nsubmit:\n  prom_path: {home}/prom\n")

    def edit(rate):
        matrix.write_text(f"source,{DST}\n{SRC},{rate}\n")

    edit(0.6)
    live = desired.LiveConfig(home, controller)
    live.start()
    r.steady()

    def poll(title, text, at):
        before = live.current.name
        with captured() as lines:
            current = live.poll()
            if current.name != before:
                lines.append(f"desired {current.name} {current.state}")
        r.cells = [r.cell(current.cells[0].rate_gbps, 0.1)]
        frame = r.tick(title, text, at=at)
        frame["log"] = lines + frame["log"]
        frame["version"] = current.name
        return frame

    edit(0.65)
    frame = poll("A bad edit", "Someone sets the link to 0.65 Gbps. That isn’t a whole number of 0.1 Gbps jobs, so the edit is rejected. The campaign continues from its saved version.", 60)
    expect(frame, reason="hold", submit=[], version="2027-01-01T120000Z")
    assert live.error
    edit(0.8)
    frame = poll("A good edit, first read", "The link is now set to 0.8 Gbps. The file is valid, but it could still be half written, so the controller waits for a second look.", 120)
    expect(frame, reason="hold", submit=[], version="2027-01-01T120000Z")
    frame = poll("Second read, same bytes", "Nothing changed in between. The edit is saved as a read-only version, and the pass adds the two jobs it needs. The first six keep running.", 180)
    expect(frame, reason="replenish", submit=[6, 7], remove=[], version="2027-01-01T120400Z")
    r.schedd.start([6, 7])
    r.schedd.report([6, 7], 0.1)
    expect(poll("In force", "Eight jobs now hold 0.8 Gbps.", 240), reason="hold", submit=[], achieved=0.8)


SCENARIOS = [
    ("slow", "A source slows down", "Report the gap. Don’t chase it.", slow_link),
    ("restart", "The controller restarts", "The queue is the record of what’s running.", restart),
    ("timeout", "A submit never answers", "An unknown outcome is settled by looking again.", lost_reply),
    ("worker", "One worker is broken", "A bad machine shouldn’t stop a healthy link.", bad_worker),
    ("link", "Every job fails at setup", "Stop, wait, then test with a few probes.", broken_link),
    ("source", "A source can’t be read", "Back off twice: in the job, then in the fleet.", unreadable),
    ("edit", "Someone edits the plan", "Never act on a file that’s half written.", live_edit),
]


def record_scenarios():
    out = []
    for key, name, lesson, play in SCENARIOS:
        with tempfile.TemporaryDirectory() as tmp:
            recorder = Recorder(Path(tmp))
            play(recorder)
            text = json.dumps(recorder.frames).replace(tmp, "$TCKESTREL_HOME")
        out.append({"id": key, "name": name, "lesson": lesson, "frames": json.loads(text)})
    return out


def plan_cases():
    """Answers of the Python planner, for check.js to compare with plan.js."""
    from tckestrel.plan import PlanError, assigned_rates, byte_targets, index_durations

    cases = []
    for job_rate in (0.05, 0.1, 0.2, 0.5, 1.0):
        for rate in (0.1, 0.2, 0.3, 0.5, 0.65, 0.7, 1, 1.9, 2.6, 3.5, 13, 100):
            try:
                rates = assigned_rates(rate, target_rate_gbps=job_rate, rate_sets=None)
            except PlanError:
                cases.append({"rate": rate, "job": job_rate, "jobs": None})
                continue
            walls, sizes = index_durations(8000, rates), byte_targets(8000, rates)
            cases.append({"rate": rate, "job": job_rate, "jobs": len(rates),
                          "walls": [walls[0], walls[len(walls) // 2], walls[-1]],
                          "bytes": [sizes[0], sizes[-1]], "total": sum(sizes)})
    return cases


def matrix(checkout):
    with (checkout / "examples" / "matrix.csv").open(newline="") as stream:
        rows = list(csv.reader(stream))
    return {"dests": rows[0][1:],
            "rows": [{"source": r[0], "rates": [float(c or 0) for c in r[1:]]} for r in rows[1:]]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tckestrel", type=Path, required=True)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    sys.path.insert(0, str(args.tckestrel.resolve() / "src"))
    files = {
        "scenarios.json": record_scenarios(),
        "matrix.json": matrix(args.tckestrel),
        "plan-cases.json": plan_cases(),
    }
    stale = []
    for name, value in files.items():
        text = json.dumps(value, ensure_ascii=False, indent=1) + "\n"
        path = DATA / name
        if args.check:
            if not path.is_file() or path.read_text(encoding="utf-8") != text:
                stale.append(name)
        else:
            DATA.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
    if stale:
        sys.exit(f"out of date: {', '.join(stale)}; run traces.py without --check")
    print("traces match" if args.check else f"wrote {', '.join(files)}")


if __name__ == "__main__":
    main()
