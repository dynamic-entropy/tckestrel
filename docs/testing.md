# Testing

TCKestrel and XrdHover are tested at three levels: decision logic in isolation, the controller against simulated HTCondor commands, and real jobs in a containerised HTCondor pool. None of these covers wide-area behaviour.

## Unit tests

TCKestrel’s decision function takes a queue snapshot, a plan and a clock, and performs no I/O. Tests can therefore construct rare states directly, such as a link whose probes fail after a stop. XrdHover’s token bucket, backoff, error classification and workload parser are tested in the same way.

## Fault injection

Substitutes for `condor_submit`, `condor_q` and `condor_rm` can be configured to fail, hang, or commit an operation and then report failure. The last mode covers the indeterminate submits that would otherwise cause duplicate jobs. The same tools are available for [local runs](campaign.md#local-run-with-a-simulated-schedd).

## Integration tests

CI starts a container with a two-site HTCondor pool, an XRootD server and the current XrdHover, then runs the controller against it. It runs on every push to `master` and every pull request. The tests assert that:

- jobs run at the site they were submitted for
- per-job mean throughput is within 15% of target
- files are opened in list order
- a finished job is replaced at the same index
- a configuration edit replaces jobs at the old rate and removes jobs of a deleted link
- a controller restart preserves running jobs, and `state: stopped` removes them
- repeated setup failures suspend the index

[Test source](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/integration/test_campaign.py) · [CI runs](https://github.com/dynamic-entropy/tckestrel/actions/workflows/test.yml)

## Coverage gaps

- **Network:** the container has no wide-area latency, loss or contention, and jobs run at tens of Mbps.
- **Replica catalog:** queries run against a substitute, not the Rucio database.
- **CMSSW on CVMFS:** the container supplies its own XRootD library.
- **Scale:** the pool runs a handful of jobs.

This site publishes no production measurements.

## Provenance of the interactive pages {#scenarios}

**Failure scenarios.** A recorder runs TCKestrel’s `run_tick` against an in-memory queue. The simulation determines which jobs start and fail, and the controller produces the decisions. Log lines are also the controller’s own, except in “Submit timeout”, where the recorder supplies the timeout error and the `pass failed` line. Assertions in the recorder check the recorded decision of each pass, not every statement in the accompanying text.

**Workload matrix.** The planner’s arithmetic is reimplemented in JavaScript and compared with the Python implementation at build time.

**Token bucket.** This is a model, not a recording. The build verifies that it respects the credit cap and the session limit.

Each build records the scenarios again from a pinned TCKestrel commit, and a difference blocks deployment. [Site source](https://github.com/dynamic-entropy/tckestrel/tree/website)
