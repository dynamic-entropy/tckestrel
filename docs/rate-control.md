# Rate control

Each xrdhover process holds its own rate with a token bucket. Credit flows in at the target rate. Every read spends credit before it starts, and waits if there isn’t enough.

<div class="live" id="bucket" data-live="bucket">Loading the simulator…</div>

This is a simplified simulation of one job. It uses xrdhover’s credit rules with 16 MiB reads. The path is idealised, with no latency, timeouts or failed reads.

**Try these:**

- **Stall for 10 seconds.** Reads that were already waiting arrive in a burst, and the job ends on plan.
- **Stall for 60 seconds at 1 Gbps.** The bucket fills up. Credit beyond 20 seconds is thrown away, so part of the data is never made up.
- **Set the path to 0.8× target.** Credit stays full and the rate stays low. A bucket can hold traffic back, but it can’t create capacity.

## The rules

| Rule | Value | Why |
| --- | --- | --- |
| Refill | The target rate | The long-run average matches the plan. |
| Opening credit | One read | The job starts at once, without a burst. |
| Cap | 20 seconds of target rate | Short stalls are made up. Long ones don’t turn into a flood. |
| Price | One read, paid before it starts | The rate stays smooth even when a session covers many reads. |
| Refund | Bytes that never arrived | A failed or short read doesn’t use up the budget. |
| Open sessions | 16 at most | A slow source can’t collect an unlimited backlog. |

An open file continues before a new one is opened. That keeps the number of file opens low and puts the load on data transfer.

## When reads fail

Refunds create a trap. If every read fails immediately, credit never runs out, and nothing slows the retries down. Failures need a limit of their own:

1. After ten sessions in a row that read nothing, the job tries **one session at a time**.
2. The wait before each try starts at 1 second and doubles up to 60 seconds.
3. Each wait is shortened by a random amount, up to half, so jobs that failed together don’t return together.
4. Any read that returns data ends the backoff at once. A few bad files in a good list cost very little.
5. After ten minutes without data, the job exits with code 3. The [controller takes over](failures.md) from there.

## Why the controller leaves the rate alone

The fleet could have been built as one loop that adds jobs until throughput matches the plan. Three things make that risky:

- **Starting is slow.** A job can sit idle for many minutes. A controller that reacts to missing throughput would keep submitting, and all those jobs would eventually start.
- **The cause is usually elsewhere.** When a source is overloaded, more readers make it worse.
- **The gap is the result.** A data challenge exists to show which links fall short. A controller that hides the shortfall removes the finding.

So idle jobs count toward the plan, and measured throughput never changes how many jobs a link should have. tckestrel does use measurements as a brake. If errors rise and most reporting jobs on a link are failing, it holds back refills.

??? info "In the code"

    - Token bucket: [`TokenBucket::TryAcquire`](https://github.com/dynamic-entropy/xrdhover/blob/b113810/src/token_bucket.cc#L26)
    - Opening credit and cap: [`ComputeBucketCapacity`](https://github.com/dynamic-entropy/xrdhover/blob/b113810/src/run_config.cc#L34)
    - Backoff: [`ReadBackoff::OnFail`](https://github.com/dynamic-entropy/xrdhover/blob/b113810/src/read_backoff.cc#L17)
    - The error brake: [`link_failing`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/controller.py#L460)
