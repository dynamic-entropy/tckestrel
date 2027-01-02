---
hide: [toc]
---
# Failures and recovery

TCKestrel recovers from failures through its normal reconciliation pass; there is no separate recovery procedure. The scenarios below replay its decisions for one 0.6 Gbps link with six jobs.

<div class="live" id="faults" data-live="faults">Loading the scenarios…</div>

The decisions were recorded by running TCKestrel’s control loop against a simulated queue. [Recording method](testing.md#scenarios)

[[transcript]]

## Reconciliation pass

1. Load the adopted plan and poll the operator’s files for an edit.
2. Query HTCondor for the campaign’s jobs.
3. Remove jobs that are outside the plan, or held for 15 minutes without a user hold.
4. Submit indexes that have no job, unless a retry timer or link stop applies.
5. Write metrics and sleep for 60 seconds.

A cold start, a restart and a steady-state pass all execute these steps.

## Indeterminate commands

A `condor_submit` that times out may have committed its transaction. TCKestrel treats the result as indeterminate: it does not record a submission or retry the command, and it ends the pass. The next queue query shows whether the jobs exist.

Definite errors are isolated by link. TCKestrel logs the error, processes the remaining links, and reports the pass as failed in its metrics.

## Failure attribution

A setup failure is a job that exits with code 2 or 127, is held for a missing library, or ends within 90 seconds without reading. The cause can be the worker, the file list, or something common to the link, so TCKestrel looks at how failures are distributed.

| Observation | Attribution | Action |
| --- | --- | --- |
| Failures confined to one worker, others healthy | Worker | Resubmit; HTCondor may match another worker. |
| One index fails setup three times | File list | Suspend that index for 15 minutes. |
| Failures across indexes and workers | Payload or site | Stop the link. |
| A job exits with code 3 | Source or file list | Suspend that index for 15 minutes. |

A link stops when all of these conditions are met:

- At least three indexes have failed, or every index on a link with fewer than three jobs.
- The workers with failures outnumber the healthy workers. A worker counts as healthy if it runs a job of this link that started in the last 15 minutes.
- The failures cover at least three workers, or at least ten jobs.

Distinct workers are counted because one faulty node that accepts and fails jobs in quick succession can produce most of the failures on a link.

## Link stop and probing

[[diagram breaker]]

This is a circuit breaker with a half-open state. Three probe jobs bound the cost of retesting a link whose cause has not been fixed.

## Source references

- Link stop threshold: [`_setup_is_broken`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/controller.py#L717)
- Probing and resumption: [`setup_stop`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/controller.py#L685)
- Index suspension: [`waiting_indexes`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/controller.py#L642)
- Per-link error isolation: [`_LinkErrors`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/run.py#L166)
- Configuration adoption: [`poll`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/desired.py#L216)
