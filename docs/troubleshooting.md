# Troubleshooting

Start with `tckestrel status`. It shows whether the last pass worked, whether your files are in force, and the state of every link. The `reason` in the log explains the latest decision.

## What the reason means

| Reason | What’s happening | What to do |
| --- | --- | --- |
| `hold` | Every slot is taken | Nothing. If the rate is low, look at the source and the network. |
| `replenish` | Empty slots were refilled | Nothing |
| `rate` | Jobs with an old rate are being replaced | Nothing. This follows an edit. |
| `no-reads` | A job read nothing for 10 minutes | Check the source endpoint and the proxy |
| `setup-wait` | One slot keeps failing at the start | Read that job’s error log |
| `setup` | The link is stopped | Read the logs of several failed jobs, then fix the cause. Probes restart the link. |
| `setup-probe` | A few jobs are testing the link | Wait for the result |
| `errors` | Most reporting jobs are failing | Check the error classes on the link dashboard |
| `submit-failed` | The link’s submit didn’t work | Read the error above it in the log |

## Common symptoms

**Jobs stay idle.** The destination has no free slot, or its name doesn’t match a site the pool knows. Check the column header in `matrix.csv`.

**Jobs end within seconds.** The program couldn’t start. Look in the job’s `logs/` directory for a missing library. `GLIBC` errors mean the binary was built for a newer system than the worker runs.

**Jobs run, but there are no metrics.** Look for `chirp:` in the job’s error log. If the files do arrive, check their permissions. node_exporter skips files that the group or everyone can write to.

**An edit has no effect.** `tckestrel status` says whether it’s waiting or was rejected, and why. A valid edit needs two passes.

**`tckestrel run` exits with code 2.** Another controller is running in this campaign directory, or the first configuration isn’t valid. The message says which.

**The rate looks too low just after a start.** The link fills as jobs find machines. Compare running jobs with planned jobs before blaming the network.

## Still stuck?

Open an issue for [TCKestrel](https://github.com/dynamic-entropy/tckestrel/issues) or [XrdHover](https://github.com/dynamic-entropy/xrdhover/issues). Include the log line with the `reason` and the versions of both. Remove host names, user names and proxy details first.
