# HTCondor jobs

TCKestrel submits one job per index of a link. The job runs at the destination site and reads from the source site.

## Worker environment

The executable is [`run_xrdhover.sh`](../src/tckestrel/run_xrdhover.sh). It takes `LD_LIBRARY_PATH` from a CMSSW release on CVMFS, then runs the XrdHover binary that was transferred with the job. Workers do not provide `libXrdCl.so.6` themselves. The rest of the CMSSW environment is not applied, because its Python breaks `condor_chirp`.

Three parts have to match:

| Part | Setting | Default |
|---|---|---|
| Worker OS | `payload.required_os` | `rhel9` |
| XrdHover binary | `payload.xrdhover_version` | `latest` |
| XRootD 6 library | `payload.cmssw` | `CMSSW_20_1_0_pre2`, with XRootD 6.0.2 |

CMSSW 15.x to 20.0 ship XRootD 5 and cannot load the binary.

Before submitting, TCKestrel downloads the [XrdHover release](https://github.com/dynamic-entropy/xrdhover/releases) to `$TCKESTREL_HOME/vendor/xrdhover/<version>/<arch>/xrdhover` if it is not there. The `linux-amd64` and `linux-aarch64` archives are AlmaLinux 9 builds. Do not put an EL10 build at that path: it fails on EL9 workers with `GLIBC_` or `GLIBCXX_` errors.

`payload.xrd_loglevel: Debug` turns on the XRootD client log in the job's stderr.

## Submit description

Jobs are submitted in chunks of up to 200, with one `condor_submit` and one `queue … from` statement per chunk. The files are kept in `$TCKESTREL_HOME/run/batches/`.

| Attribute | Value |
|---|---|
| `executable` | `run_xrdhover.sh` in the job directory |
| `arguments` | `-C <payload.cmssw> -- run job.json` |
| `transfer_input_files` | `job.json`, `files_<index>.txt`, `stamp_proc.py` and the XrdHover binary |
| `should_transfer_output` | `YES`; `results/`, stdout and stderr return to the job directory |
| `when_to_transfer_output` | `ON_EXIT_OR_EVICT` |
| `output`, `error` | `logs/<cluster>.<process>.out` and `.err` in the job directory |
| `log` | `$TCKESTREL_HOME/run/condor.log`, one event log per campaign |
| `requirements` | `GLIDEIN_CMSSite` equals `DESIRED_Sites`, plus `Arch` and `OpSys` from `submit.requirements` |
| `request_cpus`, `request_memory`, `request_disk` | `submit.requirements`: 1 CPU, 1024 MB and 2048 MB by default |
| `keep_claim_idle` | `submit.keep_claim_idle_s`, 600 seconds by default |
| `job_machine_attrs` | `GLIDEIN_CMSSite`, recorded on the job as `MachineAttrGLIDEIN_CMSSite0` |
| `x509userproxy` | The file in `X509_USER_PROXY`, for storage access |
| `want_io_proxy` | `true`, which lets `condor_chirp` write the metric file |
| `leave_in_queue` | Keeps a job that failed early for 15 minutes, so the controller can read its exit code. Not set with `submit.spool` |
| `+DESIRED_Sites` | The destination, which must be an advertised [`GLIDEIN_CMSSite`](configuration.md#campaign) |
| `+REQUIRED_OS`, `+DesiredOS` | `payload.required_os` |
| `+MaxWallTimeMins` | The job's run time, rounded up. Run times start at `plan.duration_s` and spread over a further 1,800 seconds |
| `+TckestrelJobId` | `<run_id>__<campaign_id>__<index>` |

With `auth.accounting_group`, the accounting attributes are added as [configuration.md](configuration.md#auth) describes.
