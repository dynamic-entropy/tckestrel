# Controller YAML

`TCKESTREL_HOME` is the campaign directory. The process reads it once at start and keeps that absolute path. A later change is ignored. Unset or empty means the current directory at that first read. The directory must already exist. tckestrel does not create an empty home.

```text
$TCKESTREL_HOME/
  controller.yaml
  matrix.csv
  controlroom/
    seed.lock
    latest -> YYYY-MM-DDTHHMMSSZ
    draft -> YYYY-MM-DDTHHMMSSZ
    <stamp>/{controller.yaml,matrix.csv}
  prepare/
    links.csv
    prepare_summary.json
    <source>__<dest>/job_<index>.csv
  run/
    loop_state.json
    rse_prefix.json
    filelists.lock
    tckestrel.lock
    condor.log
    jobs/<source>__<dest>/<index>/
```

`-c` is optional. Omitted, the seed is `$TCKESTREL_HOME/controller.yaml`. Given, `-c` is only that seed file. A relative `-c` is joined to the home. An absolute `-c` is that path. The seed matrix is always `$TCKESTREL_HOME/matrix.csv`, and the controller's `matrix` key is `matrix.csv`. Relative paths resolve against the home. A snapshot's `matrix` key resolves against that snapshot directory and must name its sibling `matrix.csv`. `$HOME` and `~` are expanded.

`tckestrel run` copies the selected seed controller into `controlroom/latest` when that link is missing. The copy gets `state: running` and `reason: start` when those keys are absent. The process holds `run/tckestrel.lock` until it exits. A second `tckestrel run` exits 2. `run --dry-run` prints the plan and does not take the lock. `run --test` checks the Rucio database and a condor query, and does not take the lock. A restart does not copy the seed controller again. `jobs` and `desired` follow `latest` when it exists and otherwise read the seed controller. They do not create a snapshot.

`tckestrel desired new` copies the snapshot `latest` points at into a new `YYYY-MM-DDTHHMMSSZ` directory and points `draft` at it. `latest` stays. A second `new` while `draft` exists exits 2. `new` with no `latest` exits 2.

`tckestrel desired commit` checks the draft: `state`, `reason`, the sibling `matrix.csv`, and `campaign_id`, `submit.condor_pool`, and `submit.condor_schedd` against `latest`. It then points `latest` at the draft and removes `draft`. A failed check leaves both links and exits 2. `commit` with no `draft` exits 2.

`running` prepares and refills. `paused` leaves the queue. `stopped` removes the campaign. A snapshot that fails to parse leaves the previous one in force. The first failure exits 2.

`filelists_dir` and `loop.desired_dir` are rejected. The error names `TCKESTREL_HOME`.

Prometheus textfiles stay at `submit.prom_path`. The payload cache and `secrets/` stay where they are. Job stdout and stderr stay in the job directory, because that directory is the Condor initial directory. `file_list` in `links.csv` is `<source>__<dest>` relative to `prepare/`.

Keys live under the CLI command that uses them. Flat keys and unknown keys in any section are rejected. `plan` and `submit` are required sections. `payload`, `auth`, and `loop` are optional. Copy [examples/controller.yaml](../examples/controller.yaml) and the rate table into the home as `controller.yaml` and `matrix.csv`. Do not copy the home to cmscon or vocms059.

## Logging

The log level is not a YAML key. `tckestrel --log-level` overrides `TCKESTREL_LOG_LEVEL`. The default is `INFO`. `payload.xrd_loglevel` is still the job's `XRD_LOGLEVEL`.

```yaml
campaign_id: cern-fnal
matrix: matrix.csv

plan:
  target_rate_gbps: 0.1
  read_size_bytes: 8000000
  max_session_bytes: 512000000

payload:
  xrdhover_version: "0.3.0"
  required_os: rhel9

submit:
  prom_path: <textfile directory>/
  snapshot_interval_s: 30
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
  submits_per_minute: 10
  min_job_lifetime_s: 120
  ramp_jobs_per_tick: 1
```

## Campaign

| Key | Required | Default | What it does |
|---|---|---|---|
| `campaign_id` | yes | | Name stamped on every Condor job (`TckestrelCampaign`) and used by `jobs` / `rm`. |
| `matrix` | yes | | `matrix.csv` in the home. Source×dest rates in Gbps. Rows are source CMS sites; columns are dest CMS sites (`+DESIRED_Sites`). Dest headers must be currently advertised `GLIDEIN_CMSSite` values: `condor_status -pool vocms0206.cern.ch -any -const 'mytype=="glidefactory"' -af GLIDEIN_CMSSite \| sort \| uniq`. `vocms0206` is factory ads, not `submit.condor_pool`. `0` / blank = no link. A snapshot's `matrix` key must name the sibling `matrix.csv`. |
| `site_map` | no | | Path, resolved against the home, from a CMS site to the Rucio RSE when a job list has no `rse` column. |

Dest columns are advertised glidein sites (`GLIDEIN_CMSSite` on `glidefactory` ads). Query the CMS global collector (`vocms0206.cern.ch`), not `submit.condor_pool` (`vocms4100`). Source rows are Rucio disk sites (`site_map`). T3s and `T2_CH_CERN_{HLT,P2,P5}` advertise but are not WAN dests. `tckestrel run` reads those sources from the Rucio database and writes one LFN list per job. It stamps those LFNs with pinned `root://` PFNs and hands each job its own list.

## `prepare`

`prepare.datasets` is an optional list of rules. Each rule has `src_expression`, `dest_expression`, and `types`. The expressions are Rucio RSE expressions evaluated against the matrix sites. Each site stands for the disk RSE `prepare` would read, plus that RSE’s `rse_attr_map` rows.

`*` is every matrix site on that side. A bare token matches the CMS site, the disk RSE name, the `pnn` attribute, or a boolean RSE attribute whose value is true. `key=value`, `key>value`, and `key<value` use the attribute as stored. `|` is union, `&` is intersection, and `\` is complement. Operators run left to right. Parentheses group. Site names, RSE names, and `pnn` match ignoring case. Attribute values are case-sensitive. A rule side that matches no matrix site is an error.

`types` is a comma-separated list of data tiers, or a YAML list. A tier matches one whole LFN path segment, so `AOD` leaves `AODSIM` and `MINIAOD` out.

For each matrix pair, every rule whose source and dest sets contain that pair is a candidate. The winner is the candidate whose set sits inside every other candidate. Two candidates where neither set contains the other are an error, and the message names the pair and both expressions. A pair that no rule covers keeps every available file. With no `prepare.datasets` key, every pair does that.

Pairs that share a source and the same resolved data-tier list share one replica query. `links.csv` records the tiers in `datasets`. A data tier is the `types` value (`PREMIX`, `AOD`), one LFN path segment. It is not the CMS site attribute `tier=2` inside an RSE expression.

A running pass whose adopted rules select a different data-tier list deletes `job_*.csv` for that pair and prepares it again. A job already in the queue keeps the list it was submitted with. The new `job_N.csv` is what the next submit of that index reads. A cell that is short is prepared again from the database.

## `plan`

Used by `tckestrel run`, which walks the plan. `run --dry-run` prints the same cells and exits. The matrix cell rate `R` (Gbps) is the link size. `target_rate_gbps` is the per-job token bucket. It is a campaign setting. It is not `R / X` and it is not an overshoot.

`tckestrel run` queries the Rucio database and writes `prepare/<source>__<dest>/job_N.csv`. Each file is one job's LFNs. The plan reads those files. It does not slice a separate sidecar.

Paced (`target_rate_gbps` > 0):

```text
X = R / target_rate_gbps
```

`R` must be a positive integer multiple of `target_rate_gbps` (tolerance `1e-6`). Each job’s token bucket refills at exactly `target_rate_gbps`. `X` jobs sum to `R`. CERN→FNAL at 10 Gbps and 0.1 Gbps is 100 jobs. `job.json` `target_rate` is that rate as an SI bit string (`0.1` → `"100Mbps"`). Prepare must have written at least `X` job lists for that cell.

The bucket starts with one `read_size` of credit and can bank twenty seconds (`20 × target_rate_gbps × 1e9 / 8` bytes). At 0.1 Gbps and a 16 MiB read that is 12,500,000 bytes/s, a 16,777,216 byte start, and a 250,000,000 byte cap. The first read goes immediately. The steady pace is one read every 1.34 s. A stall shorter than twenty seconds is spent later as a spike. A read larger than the cap cannot be acquired.

Uncapped (`target_rate_gbps: 0`):

```text
target_rate = "0"
X = number of complete 100 GB job lists prepare wrote for that cell
```

Prepare keeps pulling files for a source, in matrix order, until a list cannot reach 100 GB. That partial tail is unused. A cell with no complete list cannot be planned. There is no jobs knob. Cells that share a source take the remaining lists in matrix order.

Each job receives its own files, `100_000_000_000` bytes (`SLICE_BYTES`), and no other job receives those files.

### Derived values

These are not YAML keys. The loader rejects the old keys and names the value that replaces each one.

```text
bytes_per_job = 100_000_000_000
X = R / target_rate_gbps                         # target_rate_gbps > 0
X = count of complete 100 GB job lists           # target_rate_gbps = 0
job_rate_gbps = target_rate_gbps                 # 0 when uncapped
cell_hold_gbps = X * job_rate_gbps               # equals R when paced
wall_s = round(bytes_per_job * 8 / (target_rate_gbps * 1e9))
wall_s = 8000                                    # target_rate_gbps = 0
duration_s = wall_s                              # X = 1
duration_s = wall_s + index * 1800 / (X - 1)     # index 0 .. X-1
MaxWallTimeMins = max(1, ceil(duration_s / 60))
cell_room = X - idle
dest_ceiling = sum of X at that dest
campaign_ceiling = sum of X in the campaign
```

`X` is the number of Condor jobs for that cell. It is not xrdhover `max_inflight` (how many of those opens run at once; the JSON writes 16).

| Key | Required | Default | What it does |
|---|---|---|---|
| `target_rate_gbps` | no | `0.1` | Per-job token bucket, Gbps. `0` writes `target_rate: "0"` and takes `X` from the prepared 100 GB lists. Must be ≥ 0. |
| `read_size_bytes` | no | `8000000` (8 MB) | One XRootD `Read()` (`read_pattern.read_size`). Max 16 MiB. |
| `max_session_bytes` | no | `512000000` (512 MB) | Bytes of one Open..Close (`read_pattern.max_session_bytes`). Must be ≥ 1. `0` and `"auto"` are rejected. |

These keys are rejected. The error says the key is deduced and names the replacement: `min_jobs_per_cell` (`X`); `max_job_rate_gbps`, `overshoot_percent`, and `target_rate_sum_gbps` (`target_rate_gbps`); `uncapped` (`target_rate_gbps: 0`); `job_duration_s` (`wall_s`); `max_bytes_per_file` and `max_bytes_per_session` (`max_session_bytes`).

Changing `target_rate_gbps` changes `X` and `wall_s`. The running process prepares a cell again when the new `X` needs more files than the lists already on disk.

## `payload`

`tckestrel run` fetches the binary when it submits. The WN glidein does not provide `libXrdCl.so.6`; `run_xrdhover.sh` takes `LD_LIBRARY_PATH` from scram runtime of `cmssw`. Fetched `linux-amd64` is an AlmaLinux 9 binary — do not cache an el10 tarball under that name.

| Key | Required | Default | What it does |
|---|---|---|---|
| `xrdhover_version` | no | `latest` | GitHub release tag (`latest` or `0.3.0`; a leading `v` is stripped). |
| `cache_dir` | no | `$HOME/vendor/xrdhover` | Cache root: `<cache_dir>/<version>/<arch>/xrdhover`. |
| `binary` | no | unset | Pin a file; skips fetch for `linux-amd64`. Other arches still use `cache_dir`. Pin an el9 binary. |
| `cmssw` | no | `CMSSW_20_1_0_pre2` | CVMFS release whose scram `LD_LIBRARY_PATH` supplies `libXrdCl.so.6`. 15.x–20.0 still ship XRootD 5. |
| `required_os` | no | `rhel9` | Condor `+REQUIRED_OS`. Must match `cmssw` (`el9_*` → `rhel9`) and the payload ABI. |
| `xrd_loglevel` | no | unset (XrdCl default) | JDL `environment` `XRD_LOGLEVEL` (`Dump` / `Debug` / `Info` / `Warning` / `Error`). `Debug` for FNAL Auth failed. Wrapper also prints `voms-proxy-info --all` on the WN. |

## `submit`

Used by `tckestrel run` and `tckestrel jobs`. `run --test` uses the same pool and schedd for its condor query. `condor_pool` is a collector (`condor_submit -pool`). It is not a schedd. Do not set `condor_schedd: vocms4100.cern.ch`. Matchmaking lives under `submit.requirements` so `condor_submit` does not copy the submit-host Arch (aarch64 on Fedora ARM).

| Key | Required | Default | What it does |
|---|---|---|---|
| `backend` | no | `condor` | Job scheduler. `condor` is the only supported value. An unknown value fails while loading the YAML. |
| `prom_path` | yes | | node_exporter textfile directory on the schedd. Copied to `metrics.prom_path`. A set path turns ClassAds on. The loop writes `tckestrel.prom` and `tckestrel_loop_<campaign_id>.prom` there. [monitoring.md](monitoring.md). |
| `snapshot_interval_s` | no | `30` | How often xrdhover snapshots (`metrics.interval`). Chirp ClassAds and `.prom` puts share this clock. The loop writes its own `.prom` files at the end of each pass, then sleeps 60 seconds. |
| `condor_pool` | no | unset (local schedd) | Collector host for `-pool`. |
| `condor_schedd` | no | unset | Only if you have a real schedd name; then `-remote` / `-name`. |
| `keep_claim_idle_s` | no | `600` | Seconds the schedd holds the slot after exit for a matching follow-on. `0` disables. CMS pilots may still die after one job. |
| `requirements` | no | defaults below | Mapping of matchmaking pins. Unknown keys are rejected (add a named field; do not dump free-form JDL). |

### `submit.requirements`

| Key | Required | Default | What it does |
|---|---|---|---|
| `arch` | no | `X86_64` | Condor `TARGET.Arch`. `X86_64` or `aarch64` (`x86_64` / `amd64` / `linux-amd64` / `arm64` / `linux-aarch64` accepted). Also selects the xrdhover artifact (`linux-amd64` / `linux-aarch64`). CMS glideins are `X86_64`. |
| `opsys` | no | `LINUX` | Condor `TARGET.OpSys`. Only `LINUX` (`Linux` / `linux` accepted). The same expression also requires `TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites`, so the slot has to be the matrix dest. |
| `cpus` | no | `1` | Condor `request_cpus`. Alias: `request_cpus`. |
| `memory_mb` | no | `1024` | Condor `request_memory`. Aliases: `memory`, `request_memory_mb`. |
| `disk_mb` | no | `2048` | Condor `request_disk`. Aliases: `disk`, `request_disk_mb`. |

`submit.request_cpus`, `submit.request_memory_mb`, `submit.request_disk_mb`, and `submit.arch` are rejected. A top-level `requirements:` section is rejected.

### Job backend

`submit.backend` selects the scheduler. The only supported value is `condor`. An unknown value fails while loading the YAML, before the process starts. The default is `condor`, so a controller that omits the key stays on HTCondor.

`tckestrel run`, `jobs`, and `rm` talk to `tckestrel.scheduler.JobBackend`. The adapter is `tckestrel.backends.condor`. `open_backend` imports that module.

| Method | What it does |
|---|---|
| `submit(JobSpec)` | Land the workload. Returns a string job id. |
| `query` / `history` | Jobs for a campaign, optional source and dest. |
| `remove` | Remove every job in the campaign (optional source and dest). |
| `remove_jobs(ids)` | Remove specific job ids. |

`JobSpec` is the workload (executable, job dir, payload, campaign labels, resources, wall time, proxy). Condor matchmaking (`arch`, `opsys`, `required_os`, `keep_claim_idle_s`, `accounting_group`, event log) is on that spec. Only the HTCondor adapter reads it.

`JobRecord.id` is the backend key. Status is one of Idle, Running, Transferring, Held, Suspended, Completed, Removed. Rate, byte, session, hold, exit, and actual-site fields are optional.

The HTCondor adapter writes `job.sub` and runs site `condor_submit`. Each submit is one job (`queue`). Log names still use `$(Cluster)` and `$(Process)`. Job ids are `cluster.proc`. It fills the optional fields from chirp ClassAds, `MachineAttrGLIDEIN_CMSSite0`, and `RemoteHost` (`slotN@host`; `tckestrel jobs` and `tckestrel_jobs_on_worker` count hostnames). `submit.condor_pool` is `-pool`. `submit.condor_schedd` is `-remote` / `-name`.

## `auth`

Two independent credentials. Do not mix them.

- **Condor client** (schedd / collector): `secrets/tokens`, or `_condor_SEC_TOKEN_DIRECTORY` when that directory is not the one to use. `_condor_SEC_CLIENT_AUTHENTICATION_METHODS` is the method name. Not a YAML key. The token files are not committed.
- **xrdhover / storage**: `secrets/x509up` when `X509_USER_PROXY` is unset. That path is written as JDL `x509userproxy` so the WN can read. `job.json` is always `auth.mode: x509`. Storage tokens are not implemented.
- **Rucio database**: `secrets/tckestrel.env`. The copy in git has empty values. The operator fills them in and does not commit the result. A variable already in the environment wins.

Submit fails if neither `secrets/x509up` nor `X509_USER_PROXY` is a file, even when Condor uses IDTOKENS. `auth.proxy` does not turn that transfer on or off.

| Key | Required | Default | What it does |
|---|---|---|---|
| `accounting_group` | no | unset | Condor `accounting_group` / `+AccountingGroup`. |
| `proxy` | no | omitted | Mapping for xrdhover storage-proxy TTL. The proxy **file** is always `X509_USER_PROXY`. |
| `proxy.min_ttl_s` | yes, if `proxy:` is set | | Remaining storage-proxy TTL at Execute. Must be ≥ wall + 1800 + 300 s. The extra 1800 s is the longest duration jitter. |

`submit.accounting_group` and `submit.proxy_min_ttl_s` are rejected.

## `loop`

`tckestrel run` actuates these. `n_target` is `X`. Indexes are `0 .. X-1`. Idle, Running, Transferring, Suspended, and Held occupy an index. Suspended still holds its slot, so it counts as in flight. Held occupies the index and does not. A refill submits the lowest free indexes, at most `ramp_jobs_per_tick`, and never an index ≥ `X`. A removed job that is submitted again gets the same file list and starts again at the first file. The tick does not edit a running job’s `target_rate`, and it does not add jobs past `X` when the achieved rate is low.

Ceilings are `X - idle` for the cell, the sum of `X` at that dest, and the sum of `X` in the campaign. `loop.submits_per_minute` still limits the tick.

`tckestrel run` finishes a pass, sleeps 60 seconds, and starts the next pass. A long pass still sleeps 60 seconds. State is stored in `run/loop_state.json`. The campaign event log is `run/condor.log`. A job directory is `run/jobs/<source>__<dest>/<index>/`.

Each pass follows `controlroom/latest`. `state` and `reason` are top-level keys on that controller. `state` is `running`, `paused`, or `stopped`, and `reason` is required. `matrix` must name the sibling `matrix.csv`, resolved against the snapshot directory. Other relative paths resolve against the home. A snapshot whose `campaign_id`, `submit.condor_pool`, or `submit.condor_schedd` differs from `latest` is rejected. The home is not a YAML key, so a snapshot cannot move it. `running` refills a free index, prepares lists the adopted matrix is still short of, and prepares again when `prepare.datasets` selects a different data-tier list. `paused` leaves the queue unchanged. `stopped` runs `condor_rm` for the campaign. A snapshot that fails to parse leaves the previous one in force. The first failure exits 2.

Exit 2, exit 127, a `libXrdCl` / `GLIBC_` / `GLIBCXX_` / `libssl` hold, or Completed in under 90s with no bytes stops that cell. A low chirp rate does not remove a Running job. A Running job whose `MachineAttrGLIDEIN_CMSSite0` is not the asked dest is removed after `min_job_lifetime_s`. A completed index is free on the next tick.

| Key | Required | Default | What it does |
|---|---|---|---|
| `submits_per_minute` | no | `10` | Submit drip. Matchmaking delay piles up Idle jobs if the whole deficit is queued in one tick. |
| `min_job_lifetime_s` | no | `120` | Do not kill a job younger than this (token-bucket burst + scrape lag look like failure). |
| `ramp_jobs_per_tick` | no | `1` | Max new jobs added on one control tick. |

These keys are rejected. The error says the key is deduced and names the replacement: `recycle_lfn_after_s` and `rate_deadband_frac` (refill stays inside `X`); `max_idle_jobs_per_cell` (`X - idle`); `max_idle_jobs_per_dest` and `max_jobs_per_dest` (the sum of `X` at that dest); `max_jobs_global` (the sum of `X` in the campaign).
