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

Development extras: pytest, `rucio-clients`, `htcondor` (`htcondor2` bindings).

A production install (`uv sync`) uses the site Rucio and HTCondor. Source the CMS Rucio setup before resolve or submit:

```sh
source /cvmfs/cms.cern.ch/rucio/setup.sh
```

Rucio and HTCondor are imported when the corresponding command runs.

YAML is nested under `plan` / `payload` / `submit` / `auth` / `loop`. Every key is documented in [docs/configuration.md](docs/configuration.md). Paths (`matrix`, `filelists_dir`, `site_map`, `payload.binary`, `payload.cache_dir`) are resolved relative to the config file, then the current working directory. `$HOME` and `~` are expanded.

```yaml
campaign_id: premix-2026-08-29
matrix: output/bidirectional.csv
filelists_dir: output/2026-08-29/tckestrel_premix

plan:
  max_job_rate_gbps: 0.2
  min_jobs_per_cell: 1
  read_size_bytes: 8000000
  max_bytes_per_file: 32000000
  job_duration_s: 1800
  target_rate_sum_gbps: 0.4
  overshoot_percent: 10

payload:
  xrdhover_version: "0.3.0"
  required_os: rhel9

submit:
  chirp_prom_path: /home/grid/rchauhan/alloy/textfile_collector/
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
| `plan` | Print cells, `N`, job rate, sidecar counts |
| `payload` | Fetch xrdhover into `$HOME/vendor/xrdhover/<version>/linux-amd64/` |
| `resolve` | Stamp planned LFNs with pinned `root://` PFNs (rejects AAA) |
| `render` | Write `job.json` + `files.txt` for every planned cell |
| `submit` | Resolve, render, write `job.sub`, queue N jobs per cell |
| `jobs` | Query the campaign on the schedd |
| `loop` | Hold each cell at `N`. Idle counts as in-flight. `--once` for a single tick |
| `metrics` | Write campaign ClassAds as Prometheus text until the campaign queue is empty |
| `rm` | `condor_rm` the campaign |

`submit` already resolves and renders. `resolve` / `render` are preflight. The matrix selects cells.

| Flag | Commands | Notes |
|---|---|---|
| `--dry-run` | submit | Write files; do not contact the schedd |
| `--validate` | render, submit | `xrdhover validate job.json` |
| `--out` / `--job-id` | render, submit | Single-cell `N=1` only. Default job dir is under `filelists_dir`. `job-id` is the chirp series label, not a Grafana dimension |
| `--out` | metrics | Prometheus textfile path. Default YAML `chirp_prom_path/tckestrel.prom`, else `~/alloy/textfile_collector/tckestrel.prom` |
| `--interval` | metrics | Seconds between scrapes (default 60) |
| `--once` | metrics | One scrape and exit |
| `--background` | metrics | Fork, detach the tty, print `pid` / `log` / `pidfile`; child writes `<out>.log` until the queue is empty |
| `--status` | metrics | Print running/stopped from `<out>.pid` (exit 0 if running, 1 if stopped) |
| `--stop` | metrics | SIGTERM the `--background` daemon in `<out>.pid` |
| `--site-map` | resolve, render, submit | If the sidecar has no `rse` column. Else YAML `site_map:` or `filelists_dir/site_map.csv` |
| `--once` | loop | One control tick and exit |
| `--interval` | loop | Seconds between ticks (default `submit.snapshot_interval_s`) |
| `--background` | loop | Fork and detach. Log and pid are `{filelists_dir}/.tckestrel/loop.log` and `loop.pid` |
| `--status` / `--stop` | loop | Whether the background loop is running, or SIGTERM it |
| `--pool` / `--schedd` | submit, jobs, metrics, loop, rm | Override YAML `submit.condor_pool` / `submit.condor_schedd`. Pool is the collector (`-pool`), not a schedd |
| `--accounting-group` | submit | Override YAML `auth.accounting_group` (`accounting_group` / `+AccountingGroup` in the JDL) |
| `--arch` | payload | Override YAML `submit.requirements.arch`. Condor (`X86_64`) or GitHub (`linux-amd64`) names both work. |

```sh
uv run tckestrel plan --config examples/controller.yaml
uv run tckestrel payload --config examples/controller.yaml
uv run tckestrel submit --config examples/controller.yaml --dry-run
uv run tckestrel submit --config examples/controller.yaml
uv run tckestrel jobs --config examples/controller.yaml
uv run tckestrel metrics --config examples/controller.yaml --background --out ~/alloy/textfile_collector/tckestrel.prom
uv run tckestrel metrics --config examples/controller.yaml --status --out ~/alloy/textfile_collector/tckestrel.prom
uv run tckestrel metrics --config examples/controller.yaml --stop --out ~/alloy/textfile_collector/tckestrel.prom
uv run tckestrel rm --config examples/controller.yaml
```

Laptop Grafana path: run Alloy on this machine ([alloy/README.md](alloy/README.md)) so it scrapes `~/alloy/textfile_collector/`. cmscon Alloy is still for chirp files from WNs.

`submit` always needs `X509_USER_PROXY` to be a file (xrdhover storage reads). Condor IDTOKENS are a separate process env (`_condor_SEC_CLIENT_AUTHENTICATION_METHODS`) and do not replace that proxy. `export X509_USER_PROXY=$(voms-proxy-info --path)` before submit.

`resolve` needs a CMS VOMS proxy (`source /cvmfs/cms.cern.ch/rucio/setup.sh`). Packaged client endpoints: `cms-rucio.cern.ch`, `x509_proxy`. `ca_cert` from `X509_CERT_DIR`, then CVMFS grid certs, then `/etc/grid-security/certificates`. Override with `RUCIO_CONFIG`.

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
