# HTCondor integration

TCKestrel drives HTCondor through `condor_submit`, `condor_q` and `condor_rm`. HTCondor performs matchmaking, transfers the payload, and relays metrics from the workers through `condor_chirp`.

## Destination matching

Each job advertises its destination and requires a slot at that site:

```text
+DESIRED_Sites    = "T1_US_FNAL"
requirements      = (TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites)
job_machine_attrs = GLIDEIN_CMSSite
```

`job_machine_attrs` records the site of the matched slot in the job ClassAd, so the execution site can be verified independently of the requested one.

## Batched submission

Free indexes of a link are submitted in chunks of up to 200 jobs, one `condor_submit` and one `queue … from` statement per chunk. A 100-job link fills with a single command, and the chunk limit bounds the size of each schedd transaction.

Every submission of an index gets a new directory, so a replacement does not overwrite its predecessor’s logs or file list.

## Retention of failed jobs

Completed jobs normally leave the queue immediately, along with their exit codes. `leave_in_queue` retains failed and very short jobs for 15 minutes:

```text
leave_in_queue = JobStatus == 4
  && (ExitCode =?= 3 || ExitCode =?= 2 || ExitCode =?= 127 || RemoteWallClockTime < 90)
  && time() - CompletionDate < 900
```

Failure attribution therefore reads from the queue as well, and a controller restarted within that window recovers the same evidence.

## Worker runtime environment

Grid workers do not generally provide the XRootD 6 client library. Three components have to be binary-compatible:

| Part | Requirement |
| --- | --- |
| Worker environment | EL9, requested with `REQUIRED_OS` |
| XrdHover binary | Built on EL9 and sent with the job |
| XRootD 6 library | Taken from a CMS software release on CVMFS |

The wrapper script `run_xrdhover.sh` resolves the CMSSW release and exports only its `LD_LIBRARY_PATH`. Loading the full CMSSW environment would also replace Python, which breaks `condor_chirp`.

## Credentials

HTCondor credentials authorise TCKestrel to submit and remove jobs; an X.509 grid proxy authorises XrdHover to read from storage. Missing HTCondor credentials fail the submit itself. TCKestrel checks the remaining proxy lifetime before each submission and refuses to submit if the proxy would expire before the longest job could finish; the pass then fails. XrdHover repeats the check at start-up and exits with code 2.

## Source references

- Submit description: [`_batch_header`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/jdl.py#L152)
- Worker wrapper: [`run_xrdhover.sh`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/run_xrdhover.sh#L1)
- Command timeouts: [`_TIMEOUT_S`](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/src/tckestrel/backends/condor.py#L26)
