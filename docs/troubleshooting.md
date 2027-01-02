# Troubleshooting

`tckestrel status` reports the result of the last pass, whether the edited configuration is in force, and the state of each link. The `reason` field in the controller log states why a link was or was not refilled.

## Decision reasons

| Reason | Meaning | Response |
| --- | --- | --- |
| `hold` | Every index has a job | None. If throughput is low, examine the source and the network. |
| `replenish` | Free indexes were submitted | None |
| `rate` | Jobs at a superseded rate are being replaced | None; follows a configuration edit |
| `idle-cap`, `job-cap` | The refill would exceed the planned total for the link, destination or campaign | None; clears as surplus jobs leave the queue |
| `no-reads` | A job read nothing for 10 minutes | Check the source endpoint and the proxy |
| `setup-wait` | One index repeatedly fails setup | Read that job’s error log |
| `setup` | The link is stopped | Compare logs of several failed jobs and correct the common cause; probing resumes the link |
| `setup-probe` | Up to three probe jobs are testing the link | Wait for the result |
| `errors` | Errors are rising and most reporting jobs are failing | Check error classes on the link dashboard |
| `submit-failed` | `condor_submit` failed for this link | Read the preceding error in the log |

## Jobs remain idle

The destination has no matching free slot, or the column header in `matrix.csv` is not a site name known to the pool.

## Jobs exit within seconds

The payload did not start. Check the job’s `logs/` directory for a missing shared library. A `GLIBC` version error means the binary was built on a newer distribution than the worker runs.

## Running jobs without metrics

Search the job’s error log for `chirp:`. If the metric files do reach the submit host, check their permissions: node_exporter ignores files that are writable by group or others.

## Configuration edit not applied

`tckestrel status` distinguishes an edit awaiting its second read from a rejected one, and gives the validation error. A valid edit takes two passes.

## Exit code 2 from `tckestrel run`

Either another controller holds the lock on the campaign directory, or the initial configuration is invalid. The error message identifies which.

## Low throughput after start-up

Throughput ramps as HTCondor matches jobs. Compare `tckestrel_loop_running` with `tckestrel_loop_n_target` before investigating the network.

## Reporting a problem

Open an issue for [TCKestrel](https://github.com/dynamic-entropy/tckestrel/issues) or [XrdHover](https://github.com/dynamic-entropy/xrdhover/issues) with both versions and the log line containing `reason`. Remove host names, user names and proxy details first.
