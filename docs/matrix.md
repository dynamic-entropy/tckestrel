---
hide: [toc]
---
# Workload matrix

The workload matrix is a CSV file of target throughputs. TCKestrel divides each cell by the per-job rate to get a job count, then assigns every job a fixed index, run time and file list.

<div class="live" id="matrix" data-live="matrix">Loading the matrix…</div>

## Job count

`n_target = link rate / job rate`

A 10 Gbps link at 0.1 Gbps per job needs 100 jobs, with indexes 0 to 99. The quotient must be an integer. TCKestrel rejects a matrix with a remainder at validation, since rounding would change the offered load without telling the operator.

Job rate is a trade-off between failure granularity and overhead. With 100 jobs, losing one removes 1% of the link’s throughput; with five, 20%. Each job, however, occupies a batch slot and adds a queue entry, a file list and a metrics file, and all of those double when the job rate is halved.

`plan.rate_sets` assigns job rates by link size, so that large links use high-rate jobs and low-rate jobs cover the remainder. See the [configuration reference](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/docs/configuration.md#plan).

## Staggered run times

Job *k* of *n* runs for `duration_s + 1800·k/(n−1)` seconds. Without the offset, jobs that started together would also end together, and the link would drop to zero until their replacements were matched. File lists are sized to the run time, so later indexes get more data.

## Disjoint file lists

Jobs that share a source never share a file. A repeated read could be served from a cache and would then not exercise the network path. File lists are regenerated hourly, and files listed by a job that is still queued stay reserved until that job leaves the queue.

## Source references

- Job count and rates: [`assigned_rates`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/plan.py#L235)
- Staggered run times: [`job_duration_s`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/config.py#L49)
- Reserved files: [`_held_lfns`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/run.py#L675)
