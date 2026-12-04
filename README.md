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

A production install (`uv sync`) uses the site HTCondor binaries. File lists and the `root://` path come from the Rucio database through `oracledb`. The database credentials are `TCKESTREL_RUCIO_DB_USER`, `TCKESTREL_RUCIO_DB_PASSWORD`, and `TCKESTREL_RUCIO_DB_DSN`. HTCondor is imported when `run`, `jobs`, or `rm` talks to a local schedd.

YAML is nested under `plan` / `payload` / `submit` / `auth` / `loop`. Every key is documented in [docs/configuration.md](docs/configuration.md). Paths (`matrix`, `filelists_dir`, `site_map`, `payload.binary`, `payload.cache_dir`) are resolved relative to the config file, then the current working directory. `$HOME` and `~` are expanded.

```yaml
campaign_id: cern-fnal
matrix: cern_fnal.csv
filelists_dir: filelists/cern-fnal

plan:
  target_rate_gbps: 0.1
  read_size_bytes: 8000000
  max_session_bytes: 8000000

payload:
  xrdhover_version: "0.3.0"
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
| `plan` | Print cells, `X`, job rate, and prepared file-list counts |
| `payload` | Fetch xrdhover into `$HOME/vendor/xrdhover/<version>/linux-amd64/` |
| `resolve` | Stamp planned LFNs with pinned `root://` PFNs (rejects AAA) |
| `render` | Write `job.json` + `files.txt` for every planned cell |
| `run` | Hold the queue and write both `.prom` files (`tckestrel.prom` and `tckestrel_loop_<campaign_id>.prom`) |
| `run --run-once` | Resolve, render, and queue the plan |
| `jobs` | Query the campaign on the schedd |
| `rm` | `condor_rm` the campaign |

`run --run-once` resolves and renders. `resolve` / `render` are preflight. The matrix selects cells.

| Flag | Commands | Notes |
|---|---|---|
| `--dry-run` | run | With `--run-once`. Write files; do not contact the schedd |
| `--validate` | render, run | `xrdhover validate job.json` |

```sh
uv run tckestrel plan --config examples/controller.yaml
uv run tckestrel payload --config examples/controller.yaml
uv run tckestrel run --config examples/controller.yaml --run-once --dry-run
uv run tckestrel run --config examples/controller.yaml --run-once
uv run tckestrel run --config examples/controller.yaml
uv run tckestrel jobs --config examples/controller.yaml
uv run tckestrel rm --config examples/controller.yaml
```

`tckestrel run` reads `loop.desired_dir` at the start of every pass when that key is set. The pass follows `latest` to a snapshot of `matrix.csv` and `control.yaml`. `state` is `running`, `paused`, or `stopped`. A rejected snapshot leaves the previous one in force. The first failure exits 2. The pass records its start and sleeps only until that start plus `submit.snapshot_interval_s`. A pass that overruns starts the next one immediately. [docs/superpowers/specs/2026-12-03-desired-state-design.md](docs/superpowers/specs/2026-12-03-desired-state-design.md).

`tckestrel run` writes the textfile directory when it runs on the schedd. node_exporter on that host serves it. CMS monitoring stores that scrape as `job=si`. [docs/monitoring.md](docs/monitoring.md).

`tckestrel run` reads `secrets/tckestrel.env` from this checkout and uses `secrets/x509up` as the storage proxy when `X509_USER_PROXY` is unset. Condor IDTOKENS are separate: the token files live in `secrets/tokens`, and `_condor_SEC_CLIENT_AUTHENTICATION_METHODS` does not replace the proxy. Stamping a cell reads the RSE's root protocol from the database and applies `cmstfc` locally.

## Logging

Progress and errors go to stderr. Command tables stay on stdout. `--log-level` (`DEBUG`, `INFO`, `WARNING`, `ERROR`) overrides `TCKESTREL_LOG_LEVEL`. The default is `INFO`.

```sh
tckestrel --log-level DEBUG run -c controller.yaml
```

```
2026-12-03 15:05:01 INFO tckestrel.prepare: connecting to the Rucio database
```

## systemd

Puppet installs the unit. The operator does not install it, and does not run `sudo`. `deploy/tckestrel.service` stays in the repo with its placeholders (`__TCKESTREL_USER__`, `__TCKESTREL_WORKDIR__`, `__TCKESTREL_BIN__`, `__TCKESTREL_CONFIG__`, `__TCKESTREL_LOG__`, `__TCKESTREL_PROXY__`, `__TCKESTREL_ENV__`). `ExecStart` is `__TCKESTREL_BIN__ run -c __TCKESTREL_CONFIG__`. `prom_path` stays in the YAML. The service runs this checkout. It runs the venv binary. It does not use uv, and it does not use AFS.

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

`secrets/tckestrel.env` is in git with empty values. Fill in the three database variables and restrict the file. Do not commit the filled values.

```sh
chmod 600 /home/grid/rchauhan/tckestrel/secrets/tckestrel.env
```

Create the storage proxy in this checkout. `voms-proxy-init` asks for a password, so renew it in a shell before the remaining time falls under 25200 seconds. The proxy file is not committed.

```sh
cd /home/grid/rchauhan/tckestrel
voms-proxy-init -voms cms -rfc -valid 24:00 -out secrets/x509up
voms-proxy-info -file secrets/x509up -timeleft
```

Condor token files are not required on vocms059. Leave `_condor_SEC_CLIENT_AUTHENTICATION_METHODS` and `_condor_SEC_TOKEN_DIRECTORY` unset there so the host Condor config authenticates the submit. Setting them forces IDTOKENS. On another machine, token files go in `secrets/tokens`, and the process uses that directory when it contains a token file.

Start the controller from this checkout. One process only. Do not clone a second copy. No environment variables need to be exported.

```sh
cd /home/grid/rchauhan/tckestrel
.venv/bin/tckestrel run -c examples/controller.yaml
```

Ctrl-C stops that process. Stopping the process leaves the jobs in the queue. After Puppet installs the unit, `systemctl stop` does the same thing. Stopping the service leaves the jobs in the queue.

To bring in a new version, from a push on this branch or from another machine, stop the running controller first:

```sh
cd /home/grid/rchauhan/tckestrel
git pull
UV_PYTHON_INSTALL_DIR=/home/grid/rchauhan/.local/share/uv/python \
  /home/grid/rchauhan/.local/bin/uv sync --no-dev --python 3.12
```

Then start the run command again. `git pull` follows the branch that is checked out. `secrets/tckestrel.env` is tracked with empty values, so a pull that changes that template can conflict with the values you filled in; keep your values and do not commit them. If you edited code in this checkout and have not committed, skip `git pull` and run the `uv sync` line. A YAML change is the same: stop, then start the run command again. The run reads `examples/controller.yaml` and the matrix it names. It writes the file lists under `filelists_dir` from the database. Do not copy a file-list directory into the checkout.

Watch the queue from a second shell. No `PATH` and no `uv`:

```sh
cd /home/grid/rchauhan/tckestrel
.venv/bin/tckestrel jobs -c examples/controller.yaml
```

A job that is holding the link is `Running`, `MachineAttrGLIDEIN_CMSSite0` is the destination in the matrix, and the byte count increases across two queries. `JobStatus` 5 is Condor Held, which means the job is stuck.

To remove the queued campaign jobs from the schedd, from this checkout:

```sh
cd /home/grid/rchauhan/tckestrel
.venv/bin/tckestrel rm -c examples/controller.yaml
```

Stderr lines in the log use the logging format above. The unit does not set a level. The default is `INFO`.

## payload

Fetch the [linux-amd64 release](https://github.com/dynamic-entropy/xrdhover/releases) if that file is missing. That artifact name means **el9 amd64** (glibc 2.34, OpenSSL 3). An el10-built tarball will fail on `rhel9` glideins (`GLIBC_` / `GLIBCXX_`). Condor transfers the file as input; `run_xrdhover.sh` is the executable. The WN glidein does not provide `libXrdCl.so.6`. The wrapper takes `LD_LIBRARY_PATH` from scram runtime of `cmssw` (default `CMSSW_20_1_0_pre2`, XRootD 6.0.2 on el9). 15.x–20.0 CMSSW still ship XRootD 5 and will not load the binary.

| YAML key | Default |
|---|---|
| `payload.xrdhover_version` | `latest` |
| `payload.cache_dir` | `$HOME/vendor/xrdhover` |
| `payload.binary` | (unset; pin a file) |
| `payload.cmssw` | `CMSSW_20_1_0_pre2` (XRootD 6.0.2; must stay 6.x) |
| `payload.required_os` | `rhel9` (must match `cmssw` arch) |
| `payload.xrd_loglevel` | unset; `Debug` sets JDL `XRD_LOGLEVEL` (XrdCl) |

## submit file

| Submit attribute | Value |
|---|---|
| `executable` | `run_xrdhover.sh` (CMSSW `LD_LIBRARY_PATH`, then `xrdhover`) |
| `transfer_executable` | `true` |
| `arguments` | `-C CMSSW_20_1_0_pre2 -- run job.json` (`payload.cmssw`) |
| `transfer_input_files` | `job.json, files.txt`, plus the xrdhover binary. `N >= 2` also transfers `stamp_proc.py`. `files.txt` is the full sidecar. |
| `queue` | `N` when the cell has more than one job. One `condor_submit` writes N job ClassAds. `+TckestrelJobId` is `{source}__{dest}__$(Process)`. The wrapper sets `seed` to `$(Process)+1`. |
| `should_transfer_output` | `YES` (`results/` and stdout/stderr back to the job dir) |
| `when_to_transfer_output` | `ON_EXIT_OR_EVICT` |
| `output` / `error` | `logs/$(Cluster).$(Process).{out,err}` under the job dir |
| `log` | `{filelists_dir}/.tckestrel/condor.log` (campaign event log) |
| `job_machine_attrs` | `GLIDEIN_CMSSite` (copied onto the job as `MachineAttrGLIDEIN_CMSSite0`) |
| `x509userproxy` | always `X509_USER_PROXY` (must be a file at submit). Storage proxy for xrdhover, not Condor IDTOKENS. |
| `request_cpus` | `submit.requirements.cpus` (default `1`) |
| `request_memory` | `submit.requirements.memory_mb` (default `1024`) |
| `request_disk` | `submit.requirements.disk_mb` (default `2048`) |
| `keep_claim_idle` | `submit.keep_claim_idle_s` (default `600` seconds) |
| `requirements` | `TARGET.Arch` / `TARGET.OpSys` from YAML `submit.requirements` (do not inherit the submit host) |
| `+DESIRED_Sites` | dest CMS site (where the job runs). Must be a currently advertised `GLIDEIN_CMSSite` (`condor_status -pool vocms0206.cern.ch -any -const 'mytype=="glidefactory"' -af GLIDEIN_CMSSite`). |
| `+REQUIRED_OS` | `payload.required_os` (default `rhel9`) |
| `+DesiredOS` | `REQUIRED_OS` (CMS Connect, same as test.jdl) |
| `+MaxWallTimeMins` | `ceil(plan.job_duration_s / 60)`. Glideins reject a job that leaves this unset. `7200` s → `120`. |

## Tests

```sh
uv run pytest
```
