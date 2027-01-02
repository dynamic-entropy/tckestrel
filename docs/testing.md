# Testing

Three kinds of test cover different risks. This page also lists what they leave out.

## Decisions

The function that decides what to submit and remove has no side effects. Tests hand it a queue and a clock and check the answer. Rare cases, such as a link failing during its probes, take milliseconds to reproduce.

XrdHover’s token bucket, backoff, error classes and workload parser have unit tests in the same style.

## Bad infrastructure

A stand-in scheduler provides working `condor_submit`, `condor_q` and `condor_rm` commands that can be told to fail or hang. They can also do the work first and fail afterwards, which is the case that causes duplicates in practice. [Use it yourself](campaign.md#try-it-without-a-grid)

## Real jobs

On every push to `master` and every pull request, TCKestrel’s CI starts an HTCondor pool with two sites, an XRootD server and the current XrdHover in one container. The real controller submits real jobs, and tests check that:

- every job runs at the site it was sent to
- every job settles within 15% of its rate
- files are opened in list order
- a finished job is replaced in the same slot
- an edit replaces only the jobs it affects
- a restart keeps running jobs, and a stop removes them
- repeated setup failures are noticed and lead to a wait

[Test source](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/integration/test_campaign.py) · [CI runs](https://github.com/dynamic-entropy/tckestrel/actions/workflows/test.yml)

## What these tests can’t show

- **Wide-area behaviour.** The container has no real latency, packet loss or shared links. The rates it tests are around 10 Mbps per job.
- **The Rucio database.** The queries run against a stand-in catalog.
- **CMS software on CVMFS.** The container supplies its own XRootD library.
- **Large fleets.** The container runs a handful of jobs.

No production results are published on this site.

## How the interactive pages stay honest {#scenarios}

- **Failure scenarios** are recorded by running TCKestrel’s `run_tick` against a simulated queue. The simulation decides which jobs start and fail. Every decision and log line is the controller’s own. Each claim in the text has a matching assertion in the recorder.
- **The matrix** repeats the planner’s arithmetic in JavaScript. The build compares it with answers from the Python code.
- **The token bucket** is a model, and the page says so. The build checks that it respects the credit cap and session limit.

The build records the scenarios again from a fixed TCKestrel commit and refuses to publish if anything differs. [Site source](https://github.com/dynamic-entropy/tckestrel/tree/website)
