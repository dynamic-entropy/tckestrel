# Design decisions

The main design choices in TCKestrel and XrdHover, compared with their alternatives, with the cost of each. Operational limits are listed at the end.

## Full-state reconciliation

Each pass reads the entire queue and derives its actions from the difference with the plan. An event-driven controller would react faster and query less, but a missed event leaves its job count wrong until something else corrects it.

The cost is latency and query load: a failure is noticed up to one pass late, and every pass transfers the ClassAds of every campaign job.

## Job count as the setpoint

TCKestrel controls how many jobs exist and only reports the throughput they achieve. Scaling the fleet on throughput would compensate for slow links automatically, but batch queue delay would make that loop overshoot, and it would mask the links a challenge is meant to expose. [Rate control](rate-control.md#no-throughput-feedback-into-job-count) covers this in detail.

A link that can sustain only 80% of its target therefore stays at 80% until an operator intervenes.

## Rate limiting in the client

Every XrdHover process enforces its own rate. A central token service could redistribute unused budget between jobs, at the price of a wide-area dependency in the read path and a new single point of failure. Local buckets continue to work while the controller is down.

Budget is not transferable as a result: if ten jobs underperform, the other ninety do not compensate.

## Indexed jobs

A link has indexes 0 to *n*−1, each with its own file list, run time and failure history. Topping up an anonymous pool would be simpler, but could not detect duplicates or associate repeated failures with a file list.

A job removed by the controller still occupies its index for the rest of that pass, so its replacement is normally submitted on the next one. Rate changes are the exception: the replacement is submitted first and the old job is then removed in the same pass.

## Files as the control and metrics interface

Operators edit `controller.yaml` and `matrix.csv`; jobs publish Prometheus text files. This avoids running an API server, a database and a push gateway on the submit host, and ordinary tools such as `diff` apply to the plan.

File reads are not transactional. TCKestrel adopts an edit only after two consecutive passes read identical bytes, then stores it as a read-only version. The check guards against partially written files and adds one pass of delay.

## Placement by HTCondor

TCKestrel constrains each job to a site and leaves worker selection, fair share, credentials and file transfer to HTCondor. A dedicated worker pool would give control over start times, but would have to provide those functions itself and would no longer exercise production batch slots.

Start times are consequently unbounded. A link remains below target for as long as its destination has no free slots.

## Operational limits

- **No controller failover.** A file lock prevents two controllers on one campaign directory, but nothing starts a standby. Running jobs continue without the controller; finished jobs are not replaced.
- **Single submit host.** Queue, metrics and plan all depend on it.
- **Constant target rates.** The matrix can be edited at any time, but ramps and schedules are not supported.
- **No published scale limits.** Pass duration and queue-query cost have not been published for large campaigns. The integration tests cover only a few jobs.
- **CMS dependencies.** File selection queries the Rucio database directly, and site names follow the CMS pool.
- **Read traffic only.** Writes and third-party copies are out of scope.
