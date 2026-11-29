# Controller YAML

tckestrel reads one nested YAML file (`--config`). Keys live under the CLI command that uses them. Flat (unsectioned) keys and unknown keys in any section are rejected.

Paths (`matrix`, `filelists_dir`, `site_map`, `payload.binary`, `payload.cache_dir`) are resolved relative to this file, then the current working directory. `$HOME` and `~` are expanded.

`plan` and `submit` are required sections. `payload`, `auth`, and `loop` are optional (defaults apply). The live file is edited on the CMS Connect schedd (`cmscon`); a local `examples/controller.yaml` is not used on submit.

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
  pushgateway_url: https://xrdprom.cern.ch:2094
  snapshot_interval_s: 15
  condor_pool: vocms4100.cern.ch
  keep_claim_idle_s: 600
  requirements:
    arch: X86_64
    opsys: LINUX
    cpus: 1
    memory_mb: 1024
    disk_mb: 1024

auth:
  accounting_group: group_CMS.<your-group>
  proxy:
    min_ttl_s: 25200

loop:
  max_idle_jobs_per_cell: 4
  max_idle_jobs_per_dest: 20
  max_jobs_per_dest: 50
  max_jobs_global: 200
  submits_per_minute: 10
  min_job_lifetime_s: 120
  recycle_lfn_after_s: 7200
  rate_deadband_frac: 0.05
  ramp_jobs_per_tick: 1
```

## Campaign

| Key | Required | Default | What it does |
|---|---|---|---|
| `campaign_id` | yes | | Name stamped on every Condor job (`TckestrelCampaign`) and used by `jobs` / `rm`. |
| `matrix` | yes | | Path to the source×dest rate CSV (Gbps). Rows are source CMS sites; columns are dest CMS sites (`+DESIRED_Sites`). Dest headers must be currently advertised `GLIDEIN_CMSSite` values: `condor_status -pool vocms0206.cern.ch -any -const 'mytype=="glidefactory"' -af GLIDEIN_CMSSite \| sort \| uniq`. `vocms0206` is factory ads, not `submit.condor_pool`. `0` / blank = no link. |
| `filelists_dir` | no | | Spark campaign directory (`links.csv` + `filelists/`). Required before resolve / render / submit. |
| `site_map` | no | `filelists_dir/site_map.csv` if that file exists | CMS site → Rucio RSE when the sidecar has no `rse` column. |

Dest columns are advertised glidein sites (`GLIDEIN_CMSSite` on `glidefactory` ads). Query the CMS global collector (`vocms0206.cern.ch`), not `submit.condor_pool` (`vocms4100`). Source rows are Rucio disk sites (`site_map`). T3s and `T2_CH_CERN_{HLT,P2,P5}` advertise but are not WAN dests. Changing dests requires a Spark rerun.

## `plan`

Used by `tckestrel plan` (and by submit, which walks the plan). Two modes.

Capped (`uncapped: false`). For each matrix cell rate `R`:

```text
N = max(min_jobs_per_cell, ceil(R / max_job_rate_gbps))
job_rate_gbps = (R / N) × (1 + overshoot_percent / 100)
```

Uncapped (`uncapped: true`):

```text
N = min_jobs_per_cell
target_rate = "uncapped"
```

`N` is the number of Condor jobs for that cell. It is **not** xrdhover `max_inflight` (concurrent Reads inside one process). In capped mode `N` is derived from the requested `R`; overshoot only inflates the xrdhover token bucket. In uncapped mode there is no per-job rate, so `max_job_rate_gbps` and `overshoot_percent` are rejected. Each file is read to EOF (`max_bytes_per_file` omitted or `0`). A positive per-file cap is rejected.

| Key | Required | Default | What it does |
|---|---|---|---|
| `max_job_rate_gbps` | when capped | | Cap on one job’s xrdhover `--rate`. A crash costs this much throughput until replenish. Must be > 0. Rejected when `uncapped` is true. |
| `min_jobs_per_cell` | yes | | Floor on `N` when capped. The whole `N` when uncapped. Integer ≥ 1. |
| `read_size_bytes` | no | `8000000` (8 MB) | One XRootD `Read()` (`pattern.read_size`). Max 16 MiB. Not the LFN-pool slice and not bytes-per-file. |
| `max_bytes_per_file` | no | `32000000` (32 MB) when capped; `0` when uncapped | Bytes read from one file then close (`pattern.max_bytes`). `0` reads that file to EOF. A positive value is a cap and is rejected when `uncapped` is true. Do not set this to a PREMIX file size. |
| `job_duration_s` | no | `7200` | Job wall clock. Live hold: `1800`. |
| `target_rate_sum_gbps` | no | unset (use matrix as-is) | Scale every matrix cell uniformly so rates sum to this. Spark 200 Gbps campaign → `10` for a 10 Gbps hold. |
| `overshoot_percent` | no | `0` | Extra percent on the token-bucket hold. `10` → 1 Gbps requested becomes 1.1 Gbps in `job.json` `target_rate`. Does not change `N`. Rejected when `uncapped` is true. |
| `uncapped` | no | `false` | Write `target_rate: "uncapped"` and `pattern.max_bytes: "0"` (each file to EOF). The token bucket does not pace. `N` is `min_jobs_per_cell`. Omit `max_job_rate_gbps` and `overshoot_percent`. A positive `max_bytes_per_file` is rejected. |

Changing `max_job_rate_gbps`, `min_jobs_per_cell`, or `overshoot_percent` does not require a Spark rerun. Changing which sites or rates are in the matrix does.

## `payload`

Used by `tckestrel payload` and by submit (which fetches if needed). The WN glidein does not provide `libXrdCl.so.6`; `run_xrdhover.sh` takes `LD_LIBRARY_PATH` from scram runtime of `cmssw`. Fetched `linux-amd64` is an AlmaLinux 9 binary — do not cache an el10 tarball under that name.

| Key | Required | Default | What it does |
|---|---|---|---|
| `xrdhover_version` | no | `latest` | GitHub release tag (`latest` or `0.3.0`; a leading `v` is stripped). |
| `cache_dir` | no | `$HOME/vendor/xrdhover` | Cache root: `<cache_dir>/<version>/<arch>/xrdhover`. |
| `binary` | no | unset | Pin a file; skips fetch for `linux-amd64`. Other arches still use `cache_dir`. Pin an el9 binary. |
| `cmssw` | no | `CMSSW_20_1_0_pre2` | CVMFS release whose scram `LD_LIBRARY_PATH` supplies `libXrdCl.so.6`. 15.x–20.0 still ship XRootD 5. |
| `required_os` | no | `rhel9` | Condor `+REQUIRED_OS`. Must match `cmssw` (`el9_*` → `rhel9`) and the payload ABI. |
| `xrd_loglevel` | no | unset (XrdCl default) | JDL `environment` `XRD_LOGLEVEL` (`Dump` / `Debug` / `Info` / `Warning` / `Error`). `Debug` for FNAL Auth failed. Wrapper also prints `voms-proxy-info --all` on the WN. |

## `submit`

Used by `tckestrel submit` (and `jobs` / `rm` for the pool). `condor_pool` is a collector (`condor_submit -pool`). It is not a schedd. Do not set `condor_schedd: vocms4100.cern.ch`. Matchmaking lives under `submit.requirements` so `condor_submit` does not copy the submit-host Arch (aarch64 on Fedora ARM).

| Key | Required | Default | What it does |
|---|---|---|---|
| `backend` | no | `condor` | Job scheduler. `condor` is HTCondor. `diracx` is reserved and rejected until a `JobBackend` adapter exists. |
| `pushgateway_url` | no | `""` (disabled) | Pushgateway base URL written into `job.json`. Campaign: `https://xrdprom.cern.ch:2094`. Optional when chirp is used. |
| `chirp_prom_path` | no | `""` | Alloy textfile directory. When set: `sinks.chirp` in `job.json`, `want_io_proxy`, and `tckestrel metrics` `--out` default `<dir>/tckestrel.prom`. Empty: metrics writes `~/alloy/textfile_collector/tckestrel.prom` (laptop Alloy). Chirp puts and the ClassAd scrape share a directory only when this is the cmscon collector; `tckestrel.prom` is not a chirp put. |
| `snapshot_interval_s` | no | `15` without chirp; `30` when `chirp_prom_path` is set | How often xrdhover snapshots / pushes (`sinks.snapshot_interval`). Chirp ClassAds and `.prom` puts share this clock with the Pushgateway PUT. |
| `condor_pool` | no | unset (local schedd) | Collector host for `-pool`. |
| `condor_schedd` | no | unset | Only if you have a real schedd name; then `-remote` / `-name`. |
| `keep_claim_idle_s` | no | `600` | Seconds the schedd holds the slot after exit for a matching follow-on. `0` disables. CMS pilots may still die after one job. |
| `requirements` | no | defaults below | Mapping of matchmaking pins. Unknown keys are rejected (add a named field; do not dump free-form JDL). |

### `submit.requirements`

| Key | Required | Default | What it does |
|---|---|---|---|
| `arch` | no | `X86_64` | Condor `TARGET.Arch`. `X86_64` or `aarch64` (`x86_64` / `amd64` / `linux-amd64` / `arm64` / `linux-aarch64` accepted). Also selects the xrdhover artifact (`linux-amd64` / `linux-aarch64`). CMS glideins are `X86_64`. |
| `opsys` | no | `LINUX` | Condor `TARGET.OpSys`. Only `LINUX` (`Linux` / `linux` accepted). |
| `cpus` | no | `1` | Condor `request_cpus`. Alias: `request_cpus`. |
| `memory_mb` | no | `1024` | Condor `request_memory`. Aliases: `memory`, `request_memory_mb`. |
| `disk_mb` | no | `2048` | Condor `request_disk`. Aliases: `disk`, `request_disk_mb`. |

`submit.request_cpus`, `submit.request_memory_mb`, `submit.request_disk_mb`, and `submit.arch` are rejected. A top-level `requirements:` section is rejected.

### Job backend

`submit.backend` selects the scheduler. The default is `condor`, so a controller that omits the key stays on HTCondor. `diracx` is reserved and rejected at load. There is no Dirac URL, token, or site-map key.

`tckestrel submit`, `jobs`, `rm`, `loop`, and `metrics` talk to `tckestrel.scheduler.JobBackend`. Adapters live in `tckestrel.backends` (`condor` today, `diracx` beside it later). `open_backend` imports only the configured module.

| Method | What it does |
|---|---|
| `submit(JobSpec)` | Land the workload. Returns a string job id. |
| `query` / `history` | Jobs for a campaign, optional source and dest. |
| `remove` | Remove every job in the campaign (optional source and dest). |
| `remove_jobs(ids)` | Remove specific job ids. |

`JobSpec` is the workload (executable, job dir, payload, campaign labels, resources, wall time, proxy, `queue_count`). Condor matchmaking (`arch`, `opsys`, `required_os`, `keep_claim_idle_s`, `accounting_group`, event log) is on that spec. Only the HTCondor adapter reads it.

`JobRecord.id` is the backend key. Status is one of Idle, Running, Transferring, Held, Completed, Removed. Rate, byte, session, hold, exit, and actual-site fields are optional.

The HTCondor adapter writes `job.sub` and runs site `condor_submit`. `queue N` and `$(Process)` stay in that adapter. Job ids are `cluster.proc`. It fills the optional fields from chirp ClassAds, `MachineAttrGLIDEIN_CMSSite0`, and `RemoteHost` (`slotN@host`; `tckestrel jobs` and `tckestrel_jobs_on_worker` count hostnames). `--pool` and `--schedd` apply only to this adapter (`condor_pool` is `-pool`; `condor_schedd` is `-remote` / `-name`).

A future DIRACX adapter implements the same protocol. It would submit one Dirac job per proc (no `queue N`), set the Dirac site from the matrix dest, and map Dirac statuses onto the set above. It would leave rate and glidein fields empty. Chirp and dest-mismatch checks stay Condor-only until a Dirac rate source exists. Pushgateway scraping does not depend on the scheduler. The client (CLI or `diracx` Python) is not chosen.

## `auth`

Two independent credentials. Do not mix them.

- **Condor client** (schedd / collector): process environment only (`_condor_SEC_CLIENT_AUTHENTICATION_METHODS`, IDTOKEN files). Not a YAML key.
- **xrdhover / storage**: `X509_USER_PROXY` must be a file at `tckestrel submit`. That path is always written as JDL `x509userproxy` so the WN can read. `job.json` is always `auth.mode: x509`. Storage tokens are not implemented.

Submit fails if `X509_USER_PROXY` is unset or not a file, even when Condor uses IDTOKENS. `auth.proxy` does not turn that transfer on or off.

| Key | Required | Default | What it does |
|---|---|---|---|
| `accounting_group` | no | unset | Condor `accounting_group` / `+AccountingGroup`. Override with `--accounting-group` on `submit`. |
| `proxy` | no | omitted | Mapping for xrdhover storage-proxy TTL. The proxy **file** is always `X509_USER_PROXY`. |
| `proxy.min_ttl_s` | yes, if `proxy:` is set | | Remaining storage-proxy TTL intended at Execute (≥ duration + 300s). Loaded; not checked yet. |

`submit.accounting_group` and `submit.proxy_min_ttl_s` are rejected.

## `loop`

`tckestrel loop` actuates these. One tick per matrix cell: reconcile Condor, read achieved rate (Pushgateway `src_dst` when `submit.pushgateway_url` is set, otherwise the sum of Running chirp gauges), then submit only the deficit that Idle+Running jobs have not already covered. Idle produces zero rate and still counts as in-flight. When the payload is rate-capped, the tick can raise `N` above the plan if the achieved rate stays below the cell target. When `plan.uncapped` is true, `N` stays `min_jobs_per_cell`: the tick only fills that count back up. It does not edit a running job’s `target_rate`.

`tckestrel loop --once` is a single tick. With no `--once`, the period is `submit.snapshot_interval_s` (override with `--interval`). State is `{filelists_dir}/.tckestrel/loop_state.json`.

Exit 2, exit 127, a `libXrdCl` / `GLIBC_` / `GLIBCXX_` / `libssl` hold, or Completed in under 90s with no bytes stops that cell. Exit 1 and a Running job at ~0 after `min_job_lifetime_s` are removed and not replaced on that tick. A Running job whose `MachineAttrGLIDEIN_CMSSite0` is not the asked dest is removed after the same grace. Recycle (more submits while `shortfall` is true) waits until `recycle_lfn_after_s`.

| Key | Required | Default | What it does |
|---|---|---|---|
| `max_idle_jobs_per_cell` | no | `4` | Max Idle jobs on one matrix cell. Stops submitting because Mbps is low while dest is still matching. |
| `max_idle_jobs_per_dest` | no | `20` | Max Idle at one dest, summed across cells that land there. |
| `max_jobs_per_dest` | no | `50` | Max Idle+Running at one dest. |
| `max_jobs_global` | no | `200` | Max Idle+Running in the campaign. |
| `submits_per_minute` | no | `10` | Submit drip. Matchmaking delay overshoots if the whole deficit is queued in one tick. |
| `min_job_lifetime_s` | no | `120` | Do not kill a job younger than this (token-bucket burst + scrape lag look like failure). |
| `recycle_lfn_after_s` | no | `7200` | Cache-TTL policy for reusing LFNs on sidecar `shortfall` (control loop). Submit stamps the full sidecar; jobs sample it at random. |
| `rate_deadband_frac` | no | `0.05` | Skip raising `N` above the plan when achieved rate is within this fraction of target. Replacing a finished job still happens, so `N` does not drift inside the band. Does not raise `N` when `plan.uncapped` is true. |
| `ramp_jobs_per_tick` | no | `1` | Max new jobs added on one control tick. |
