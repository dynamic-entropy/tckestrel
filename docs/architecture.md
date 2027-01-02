# Architecture

TCKestrel runs as a single process on an HTCondor submit host. It reads the throughput matrix, resolves files through the Rucio database, and submits XrdHover jobs that read across the wide-area network from source storage to a destination worker.

[[diagram architecture]]

## Lifecycle of a link

For a cell of 10 Gbps from CERN to Fermilab at 0.1 Gbps per job:

1. **Planning.** The cell expands to 100 job indexes.
2. **File selection.** TCKestrel queries the Rucio database for files with an available disk replica at CERN and writes one list per index.
3. **Source pinning.** Each logical file name is resolved to a physical path on CERN’s storage endpoint. Global redirectors are rejected, because they can redirect a read to another site.
4. **Destination pinning.** The submit description requires `GLIDEIN_CMSSite` to equal the destination, so only Fermilab slots match.
5. **Execution.** XrdHover reads from CERN at 0.1 Gbps and discards the data.
6. **Telemetry.** Every 30 seconds the job writes a Prometheus text file to the submit host through `condor_chirp`.
7. **Reconciliation.** The next pass compares the queue with the plan and submits any index that has no job.

Pinning both endpoints is what allows throughput to be attributed to a link.

## State ownership

| State | Authority | Effect of losing it |
| --- | --- | --- |
| Existing jobs | HTCondor queue | The jobs are lost as well; the next pass resubmits them. |
| Plan in force | Read-only version on the submit host | The operator’s files are validated and adopted again. |
| Retry timers, stopped links | `loop_state.json` | Timers restart. No job is duplicated. |
| Replica locations | Rucio | Existing file lists stay in use; regeneration is deferred. |
| Token balance | XrdHover process | Lost with the job. |
| Per-job metrics | One file per job | Rewritten at the next 30-second snapshot. |

HTCondor is the only record of which jobs exist. `loop_state.json` stores retry policy and never a job inventory, which would need its own consistency protocol against the queue.

## Level-triggered reconciliation

TCKestrel reads the complete queue on every pass and computes the difference from the plan. It does not subscribe to job events, so there is no event to miss, and a restart needs no replay.

Passes are idempotent because jobs have identities. A job ID is `source__destination__campaign__index`, and “index 42 has no job” is a condition that can be re-evaluated safely. A plain count would not say which file list or run time the replacement needs. The same ID joins queue entries, metric files and dashboard series.

## Time scales

[[timescales]]

The components share no clock or consensus protocol. Each acts on its latest observation, and a late pass or metrics file delays a decision without invalidating it.

## Source references

- Reconciliation pass: [`_one_pass`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/run.py#L492)
- Decision function (no I/O): [`plan_tick`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/controller.py#L319)
- Persistent loop state: [`LoopState`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/controller.py#L91)
- Job ID format: [`scoped_job_id`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/scheduler.py#L44)
- XrdHover run loop: [`RunEngine`](https://github.com/dynamic-entropy/xrdhover/blob/b113810/src/run_command.cc#L78)
