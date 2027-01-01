# tckestrel

Fleet controller for [xrdhover](https://github.com/dynamic-entropy/xrdhover) WAN-hold jobs on HTCondor.

A matrix cell `(source, dest)` means: land the job at dest (`+DESIRED_Sites`) and read pinned `root://` PFNs at source. That is the WAN link being held.

The job executable is `run_xrdhover.sh`. It sources CMS `cmsset_default.sh`, takes `LD_LIBRARY_PATH` from scram runtime of `cmssw` (default `CMSSW_20_1_0_pre2`), then execs the transferred `xrdhover`. That release ships XRootD 6.0.2 (`libXrdCl.so.6`) on el9, which matches `required_os: rhel9`. The rest of cmsenv is not applied (glidein Python / `PATH` / `X509_*` stay). The fetched `linux-amd64` binary is itself an AlmaLinux 9 build — do not cache an el10 tarball under that name.

Managed with [uv](https://docs.astral.sh/uv/).

## Install

```sh
uv sync --group dev
```

Runtime dependency: PyYAML.

Development extras: pytest and `htcondor` (`htcondor2` bindings).

On the schedd host, follow [## systemd](#systemd). Puppet installs the unit later. Until then, run the checkout as the login user. A bare `uv sync` in this section is for development on your laptop.

A production install (`uv sync`) uses the site HTCondor binaries. File lists and the `root://` path come from the Rucio database through `oracledb`. The database credentials are `TCKESTREL_RUCIO_DB_USER`, `TCKESTREL_RUCIO_DB_PASSWORD`, and `TCKESTREL_RUCIO_DB_DSN`. HTCondor is imported when `run`, `run --test`, or `jobs` talks to a local schedd.

YAML is nested under `plan` / `payload` / `submit` / `auth` / `loop`. Every key is documented in [docs/configuration.md](docs/configuration.md). `TCKESTREL_HOME` is the campaign directory. Relative paths resolve against that home. `$HOME` and `~` are expanded. `-c` / `--config` names another controller file, as in `tckestrel run --config other.yaml`. The matrix is always `$TCKESTREL_HOME/matrix.csv`.

```yaml
campaign_id: cern-fnal
matrix: matrix.csv

plan:
  target_rate_gbps: 0.1
  read_size_bytes: 8000000
  max_session_bytes: 512000000

payload:
  xrdhover_version: "0.7.0"
  required_os: rhel9

submit:
  prom_path: <textfile directory>/
  snapshot_interval_s: 30
  condor_pool: vocms4100.cern.ch
  requirements:
    arch: X86_64
    opsys: LINUX
    cpus: 1
    memory_mb: 1024
    disk_mb: 2048
```

## CLI

```text
tckestrel COMMAND -c/--config YAML
```

| Command | What it does |
|---|---|
| `run` | Hold the queue and write both `.prom` files (`tckestrel.prom` and `tckestrel_loop_<campaign_id>.prom`) |
| `jobs` | Query the campaign on the schedd |
| `diff` | Show what the edited `controller.yaml` and `matrix.csv` would change |
| `status` | Show the version in force, whether the last pass finished, and each link's jobs |
| `rollback [VERSION]` | Copy an earlier version back over the two files |

One `tckestrel run` holds `run/tckestrel.lock` until it exits. A second `tckestrel run` exits 2. The matrix selects cells.

| Flag | Commands | Notes |
|---|---|---|
| `--dry-run` | run | For the files as edited, print cells, `X`, and file-list counts, then exit. No database query and no submit |
| `--test` | run | Check the Rucio database and a condor query, then exit |

```sh
# $TCKESTREL_HOME contains controller.yaml and matrix.csv
uv run tckestrel run --dry-run
uv run tckestrel run --test
uv run tckestrel run
uv run tckestrel jobs
```

To change a running campaign, edit `controller.yaml` and `matrix.csv` in the home. `tckestrel run` adopts an edit that is valid and unchanged since the previous pass, and saves each adopted version under `controlroom/`. A bad edit is logged and leaves the version in force. `state` is `running`, `paused`, or `stopped`. There is no confirmation step, so run `tckestrel diff` before a large edit. The contract is [docs/configuration.md](docs/configuration.md).

`tckestrel run` writes the textfile directory when it runs on the schedd. node_exporter on that host serves it. CMS monitoring stores that scrape as `job=si`. [docs/monitoring.md](docs/monitoring.md).

`tckestrel run` reads the file `TCKESTREL_ENV` names. When that variable is unset, it reads `$TCKESTREL_HOME/tckestrel.env` if the file is there. A variable already in the environment wins. The storage proxy is only `X509_USER_PROXY`. When that is unset, the process sets it from `voms-proxy-info --path`. The time-left check is `voms-proxy-info --file $X509_USER_PROXY`. Condor client auth does not replace the proxy. Stamping a cell reads the RSE's root protocol from the database and applies `cmstfc` locally.

## Logging

Progress and errors go to stderr. Command tables stay on stdout. `--log-level` (`DEBUG`, `INFO`, `WARNING`, `ERROR`) overrides `TCKESTREL_LOG_LEVEL`. The default is `INFO`.

```sh
tckestrel --log-level DEBUG run -c controller.yaml
```

```
2026-12-03 15:05:01 INFO tckestrel.prepare: connecting to the Rucio database
```

## systemd

Puppet installs the unit. The operator does not install it, and does not run `sudo`. `deploy/tckestrel.service` stays in the repo with its placeholders (`__TCKESTREL_USER__`, `__TCKESTREL_WORKDIR__`, `__TCKESTREL_BIN__`, `__TCKESTREL_HOME__`, `__TCKESTREL_LOG__`, `__TCKESTREL_PROXY__`, `__TCKESTREL_ENV__`). `Environment=TCKESTREL_HOME=__TCKESTREL_HOME__`. `ExecStart` is `__TCKESTREL_BIN__ run`. `WorkingDirectory` stays the checkout. `prom_path` stays in the YAML. The service runs this checkout. It runs the venv binary. It does not use uv, and it does not use AFS.

Until that unit exists, run the same binary as user `rchauhan`. This example is vocms059. Another host uses the same steps with its own paths.

```sh
ssh vocms059.cern.ch
cd /home/grid/rchauhan
git clone --branch master https://github.com/dynamic-entropy/tckestrel.git
cd tckestrel
curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/home/grid/rchauhan/.local/bin sh
UV_PYTHON_INSTALL_DIR=/home/grid/rchauhan/.local/share/uv/python \
  /home/grid/rchauhan/.local/bin/uv sync --no-dev --python 3.12
readlink -f .venv/bin/python
```

That block is once, when the checkout is first created. Opening a new shell does not repeat this. The service and `.venv/bin/tckestrel` use the interpreter the venv already points at. `uv sync` does not move an existing `.venv`. The `readlink` target must be under `/home/grid/rchauhan`. If it points at `/afs`, remove `.venv` and run the `uv sync --no-dev --python 3.12` line again.

`uv sync` without `--no-dev` installs the `dev` group, including `htcondor`, which has no wheel for Python 3.15. The checkout is pinned to 3.12.

`TCKESTREL_ENV` points at the env file. When it is unset, the process reads `$TCKESTREL_HOME/tckestrel.env`. [deploy/tckestrel.env.example](deploy/tckestrel.env.example) lists the names. The file is gitignored. Restrict it. Do not commit the filled values.

```sh
chmod 600 "$TCKESTREL_HOME/tckestrel.env"
```

The storage proxy is `X509_USER_PROXY`. When that is unset, the process runs `voms-proxy-info --path`. Renew the proxy before the remaining time falls under 25200 seconds. The time-left check uses that same file.

```sh
export X509_USER_PROXY=$(voms-proxy-info --path)
voms-proxy-info --file "$X509_USER_PROXY" --timeleft
```

Condor token files are not required on vocms059. Leave `_condor_SEC_CLIENT_AUTHENTICATION_METHODS` and `_condor_SEC_TOKEN_DIRECTORY` unset in the env file there so the host Condor config authenticates the submit. Setting them forces IDTOKENS. On another machine, set `_condor_SEC_TOKEN_DIRECTORY` to the directory that holds the token files.

Start the controller from this checkout. One process only. Do not clone a second copy. `TCKESTREL_HOME` is the campaign directory. It holds `controller.yaml` and `matrix.csv`. Copy [examples/controller.yaml](examples/controller.yaml) and [examples/matrix.csv](examples/matrix.csv) there under those names.

```sh
cd /home/grid/rchauhan/tckestrel
TCKESTREL_HOME=/home/grid/rchauhan/campaign .venv/bin/tckestrel run
```

Ctrl-C stops that process, once the pass it is in has finished. Stopping the process leaves the jobs in the queue. After Puppet installs the unit, `systemctl stop` does the same thing. Stopping the service leaves the jobs in the queue.

To bring in a new version, from a push on this branch or from another machine, stop the running controller first:

```sh
cd /home/grid/rchauhan/tckestrel
git pull
UV_PYTHON_INSTALL_DIR=/home/grid/rchauhan/.local/share/uv/python \
  /home/grid/rchauhan/.local/bin/uv sync --no-dev --python 3.12
```

Then start the run command again. `git pull` follows the branch that is checked out. `tckestrel.env` is gitignored, so a pull leaves it in place. If you edited code in this checkout and have not committed, skip `git pull` and run the `uv sync` line. A restart resumes the version in force. To change the campaign, edit the two files in the home while the controller runs, and check the effect with:

```sh
cd /home/grid/rchauhan/tckestrel
TCKESTREL_HOME=/home/grid/rchauhan/campaign .venv/bin/tckestrel diff
TCKESTREL_HOME=/home/grid/rchauhan/campaign .venv/bin/tckestrel status
```

The run writes the file lists under `prepare/` from the database. Do not copy a file-list directory into the checkout.

Watch the queue from a second shell. No `PATH` and no `uv`:

```sh
cd /home/grid/rchauhan/tckestrel
TCKESTREL_HOME=/home/grid/rchauhan/campaign .venv/bin/tckestrel jobs
```

A job that is holding the link is `Running`, `MachineAttrGLIDEIN_CMSSite0` is the destination in the matrix, and the byte count increases across two queries. `JobStatus` 5 is Condor Held, which means the job is stuck. Stopping the process leaves those jobs in the queue.

Stderr lines in the log use the logging format above. The unit does not set a level. The default is `INFO`.

## payload

`tckestrel run` fetches the [linux-amd64 release](https://github.com/dynamic-entropy/xrdhover/releases) to `$TCKESTREL_HOME/vendor/xrdhover/<version>/<arch>/xrdhover` before `condor_submit` when that file is missing, and reads it before submit. The schedd transfers that path. That artifact name means **el9 amd64** (glibc 2.34, OpenSSL 3). An el10-built tarball will fail on `rhel9` glideins (`GLIBC_` / `GLIBCXX_`). Condor transfers the file as input; `run_xrdhover.sh` is the executable. The WN glidein does not provide `libXrdCl.so.6`. The wrapper takes `LD_LIBRARY_PATH` from scram runtime of `cmssw` (default `CMSSW_20_1_0_pre2`, XRootD 6.0.2 on el9). 15.x–20.0 CMSSW still ship XRootD 5 and will not load the binary.

| YAML key | Default |
|---|---|
| `payload.xrdhover_version` | `latest` |
| `payload.cmssw` | `CMSSW_20_1_0_pre2` (XRootD 6.0.2; must stay 6.x) |
| `payload.required_os` | `rhel9` (must match `cmssw` arch) |
| `payload.xrd_loglevel` | unset; `Debug` sets JDL `XRD_LOGLEVEL` (XrdCl) |

## submit file

| Submit attribute | Value |
|---|---|
| `executable` | `$(idir)/run_xrdhover.sh` (CMSSW `LD_LIBRARY_PATH`, then `xrdhover`) |
| `transfer_executable` | `true` |
| `arguments` | `-C CMSSW_20_1_0_pre2 -- run job.json` (`payload.cmssw`) |
| `transfer_input_files` | `job.json`, `files_$(idx).txt`, `stamp_proc.py` (read from `initialdir`), and the xrdhover binary. The wrapper copies `files_{index}.txt` to `files.txt`. |
| `queue` | one `queue from` per chunk of 200 slots. Each row is one index. `initialdir` is `$(idir)`. `+TckestrelJobId` is `{run_id}__{campaign_id}__{index}`. |
| `should_transfer_output` | `YES` (`results/` and stdout/stderr back to the job dir) |
| `when_to_transfer_output` | `ON_EXIT_OR_EVICT` |
| `output` / `error` | `logs/$(Cluster).$(Process).{out,err}` under the job dir |
| `log` | `$TCKESTREL_HOME/run/condor.log` (campaign event log) |
| `job_machine_attrs` | `GLIDEIN_CMSSite` (copied onto the job as `MachineAttrGLIDEIN_CMSSite0`) |
| `x509userproxy` | always `X509_USER_PROXY` (must be a file at submit). Storage proxy for xrdhover, not Condor IDTOKENS. |
| `request_cpus` | `submit.requirements.cpus` (default `1`) |
| `request_memory` | `submit.requirements.memory_mb` (default `1024`) |
| `request_disk` | `submit.requirements.disk_mb` (default `2048`) |
| `keep_claim_idle` | `submit.keep_claim_idle_s` (default `600` seconds) |
| `requirements` | `TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites`, plus `TARGET.Arch` / `TARGET.OpSys` from YAML `submit.requirements` (do not inherit the submit host) |
| `+DESIRED_Sites` | dest CMS site (where the job runs). Must be a currently advertised `GLIDEIN_CMSSite` (`condor_status -pool vocms0206.cern.ch -any -const 'mytype=="glidefactory"' -af GLIDEIN_CMSSite`). |
| `+REQUIRED_OS` | `payload.required_os` (default `rhel9`) |
| `+DesiredOS` | `REQUIRED_OS` (CMS Connect, same as test.jdl) |
| `+MaxWallTimeMins` | `ceil(duration / 60)` for that index. The base is `plan.duration_s` (8000 s → 134). The last index of a rate adds 1800 s. |

## Tests

```sh
uv run pytest
```

`tests/fake_schedd.py` runs the real controller on a laptop, against stand-in Condor commands and a stand-in file catalog. No job runs. It can make a Condor command fail or hang, and hold or finish a link's jobs:

```sh
export TCKESTREL_HOME=/tmp/campaign   # holds controller.yaml and matrix.csv
uv run python tests/fake_schedd.py run
```

From a second shell with the same `TCKESTREL_HOME`:

```sh
uv run python tests/fake_schedd.py fault condor_q fail 3
uv run python tests/fake_schedd.py status
```

Set `submit.prom_path` in that `controller.yaml` to a local directory.

### Integration tests

```sh
integration/run.sh                 # needs docker, and xrdhover in ../xrdhover
integration/run.sh -k finished     # arguments go to pytest
```

One el9 container runs an HTCondor pool with two sites, an XRootD server, and xrdhover built from `XRDHOVER_DIR` (default `../xrdhover`). The real controller submits real jobs. They read over `root://` and report through `condor_chirp`. Two parts are stand-ins: the Rucio database, and CVMFS, whose `libXrdCl` is the container's own. The container tests neither the SQL nor the CMSSW libraries. Job directories and logs are left in `integration/output/`.

GitHub Actions runs `uv run pytest` and `integration/run.sh` on every pull request, on every push to `master`, and on every `v*` or `ci-*` tag, with the `master` branch of xrdhover. Push a `ci-*` tag to test a commit that is not released. Start the workflow by hand to test another xrdhover branch or tag.
