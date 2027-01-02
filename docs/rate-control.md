# Rate control

XrdHover limits throughput with a token bucket measured in bytes. Tokens accrue at the target rate, and a read must acquire tokens for its full size before it is issued.

<div class="live" id="bucket" data-live="bucket">Loading the simulator…</div>

The simulator models one job with 16 MiB reads and XrdHover’s admission rules. Its network path has a fixed capacity and can stall; latency, timeouts and failed reads are not modelled.

Three configurations illustrate the limits of token-bucket pacing:

- **10-second stall:** outstanding reads complete in a burst after the stall, and cumulative throughput returns to target.
- **60-second stall at 1 Gbps:** the bucket saturates at 20 seconds of credit. Tokens beyond the cap are discarded, so the remaining deficit is permanent.
- **Path capacity of 0.8× target:** the bucket stays near its cap while throughput is bounded by the path. Admission control can only reduce load.

## Token bucket parameters

| Parameter | Value | Consequence |
| --- | --- | --- |
| Refill rate | Target rate | Long-run throughput converges on the target. |
| Initial balance | One read | The first read is immediate; there is no start-up burst. |
| Capacity | 20 s of target rate | Bounds the credit accumulated during a stall. |
| Charge | Size of one read, before issue | Pacing does not depend on session length. |
| Refund | Bytes requested but not received | Failed and short reads do not consume budget. |
| Session limit | 16 in flight | Bounds concurrency when the source is slow. |

XrdHover continues an open file before opening another, which limits metadata load on the source.

## Recoverable deficit

After a stall, a job can recover the accumulated credit plus the reads that were already paid for and are still outstanding. The second part depends on the rate. Sixteen outstanding 16 MiB reads represent 21 seconds of traffic at 100 Mbps, but only 2 seconds at 1 Gbps. A 30-second stall is therefore fully recovered at 100 Mbps and leaves a permanent deficit at 1 Gbps.

## Failure backoff

Refunds remove the rate limit from failing reads: if every read fails immediately, the balance never falls and sessions would retry without delay. A separate backoff covers that case.

After ten consecutive failed sessions, XrdHover allows one session at a time. The delay before each attempt doubles from 1 second to 60 seconds and is multiplied by a random factor between 0.5 and 1, which decorrelates jobs that failed together. Any successful read resets the backoff. After ten minutes without a successful read, the process exits with code 3, and [TCKestrel delays the replacement](failures.md#failure-attribution).

## No throughput feedback into job count

TCKestrel does not add jobs when a link runs below target. Three properties of the system make throughput an unsuitable input for the job count:

- **Actuation delay:** a submitted job may stay idle for minutes or hours. A controller reacting to missing throughput would continue submitting during that time and overshoot when the backlog started.
- **External bottlenecks:** if the source or the network is saturated, more readers increase contention without increasing throughput.
- **Measurement validity:** a data challenge has to identify links that cannot sustain their target. Compensating with more jobs would mask them.

Idle jobs therefore count toward `n_target`. Job metrics can only inhibit submission: refills are withheld with `reason=errors` while a link’s error count is rising and more than half of its reporting jobs have more failed than completed sessions.

## Source references

- Token bucket: [`TokenBucket::TryAcquire`](https://github.com/dynamic-entropy/xrdhover/blob/v0.7.1/src/token_bucket.cc#L26)
- Bucket capacity: [`ComputeBucketCapacity`](https://github.com/dynamic-entropy/xrdhover/blob/v0.7.1/src/run_config.cc#L34)
- Failure backoff: [`ReadBackoff::OnFail`](https://github.com/dynamic-entropy/xrdhover/blob/v0.7.1/src/read_backoff.cc#L17)
- Refill inhibition on errors: [`link_failing`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/controller.py#L460)
