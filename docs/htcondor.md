# HTCondor integration

TCKestrel uses the standard `condor_submit`, `condor_q` and `condor_rm` tools. HTCondor matches jobs to machines, moves files and carries the metrics home.

## Landing at the right site

Each job names its destination and accepts nothing else:

```text
+DESIRED_Sites    = "T1_US_FNAL"
requirements      = (TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites)
job_machine_attrs = GLIDEIN_CMSSite
```

The last line copies the site of the matched machine onto the job. You can then check where a job really ran, not only where it was sent.

## Submitting in batches

Free slots are submitted in groups of up to 200, with one `queue … from` statement per group. Filling a 100-job link takes one command. Groups also keep each transaction short, so a large campaign doesn’t lock the shared queue.

Every submit gets a new working directory. A replacement never overwrites the logs or file list of the job before it.

## Keeping failed jobs visible

A finished job normally leaves the queue at once and takes its exit code with it. TCKestrel asks HTCondor to keep some of them for 15 minutes:

```text
leave_in_queue = JobStatus == 4
  && (ExitCode =?= 3 || ExitCode =?= 2 || ExitCode =?= 127 || RemoteWallClockTime < 90)
  && time() - CompletionDate < 900
```

The next few passes can see what went wrong, and a controller that restarts in that time still finds the evidence.

## Starting the program on someone else’s machine

Grid workers don’t have the XRootD 6 library, and you can’t install it there. Three things have to match:

| Part | Requirement |
| --- | --- |
| Worker environment | EL9, requested with `REQUIRED_OS` |
| XrdHover binary | Built on EL9 and sent with the job |
| XRootD 6 library | Taken from a CMS software release on CVMFS |

A small wrapper script finds the release that fits the worker. It takes **only the library path** from that release. Loading the full environment would also replace Python, which breaks the HTCondor tool that sends metrics.

## Two sets of credentials

HTCondor credentials let TCKestrel manage jobs. The grid proxy lets XrdHover read from storage. They’re separate, and they fail differently. Without the first, nothing is submitted. With an expired proxy, jobs start and then exit with code 2.

??? info "In the code"

    - Submit description: [`_batch_header`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/jdl.py#L152)
    - Wrapper: [`run_xrdhover.sh`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/run_xrdhover.sh#L1)
    - Command timeouts: [`_TIMEOUT_S`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/backends/condor.py#L26)
