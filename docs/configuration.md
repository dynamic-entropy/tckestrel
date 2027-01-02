# Controller YAML

`TCKESTREL_HOME` is the campaign directory. The process reads it once at start and keeps that absolute path. A later change is ignored. Unset or empty means the current directory at that first read. The directory must already exist. tckestrel does not create an empty home.

```text
$TCKESTREL_HOME/
  controller.yaml
  matrix.csv
  controlroom/
    latest -> YYYY-MM-DDTHHMMSSZ
    <stamp>/{controller.yaml,matrix.csv}
  prepare/
    links.csv
    prepare_summary.json
    <source>__<dest>/job_<index>.csv
  run/
    loop_state.json
    last_pass.json
    rse_prefix.json
    prepare.lock
    tckestrel.lock
    condor.log
    batches/
    jobs/<source>__<dest>/<index>/<generation>/
  vendor/xrdhover/<version>/<arch>/xrdhover
```

`-c` is optional and names the controller file. Omitted, it is `$TCKESTREL_HOME/controller.yaml`. A relative `-c` is joined to the home. An absolute `-c` is that path. The matrix is always `$TCKESTREL_HOME/matrix.csv`, and the controller's `matrix` key names that file. Relative paths resolve against the home. `$HOME` and `~` are expanded.

## Changing a running campaign

Edit `controller.yaml` and `matrix.csv` in the home. `tckestrel run` reads both at the start of each pass. It adopts an edit that is valid and unchanged since the previous pass, so an edit takes effect on the second pass that sees it. Nothing asks for confirmation: a matrix with fewer links removes the jobs of the missing ones. Run `tckestrel diff` first to see what an edit does.

| Command | What it does |
|---|---|
| `tckestrel diff` | Compares the home files with the version in force: links, rates, job counts, and settings. Exits 2 when the home files are not valid |
| `tckestrel run --dry-run` | Prints the plan for the home files |
| `tckestrel status` | The version in force, whether the home files match it, wait, or were rejected, the last five versions, and each link's jobs |
| `tckestrel rollback [VERSION]` | Copies a saved version over the home files. Without `VERSION`, the newest earlier one that differs from the version in force. A home file that no version holds is kept as `<name>.<stamp>.bak`. The running process adopts the result like any edit |

A file that is missing, does not parse, or fails a check leaves the version in force. So does a change to `campaign_id`, `submit.condor_pool`, or `submit.condor_schedd`. The log has one `desired state rejected` warning for each new error, and `tckestrel_loop_config_rejected` is 1 until the files are valid again. A bad file at the first start exits 2.

`state` is `running`, `paused`, or `stopped`, and defaults to `running`. `running` prepares and refills. `paused` leaves the queue. `stopped` removes the campaign. `reason` is optional text, saved with the version.

Every adopted version is saved read-only, as written, in `controlroom/<stamp>/`, and `controlroom/latest` names the one in force. The process runs from that copy. A restart resumes it, and adopts at once an edit made while the process was down. `jobs` and `run --test` read the version in force.

The process holds `run/tckestrel.lock` until it exits. A second `tckestrel run` exits 2. `run --dry-run` and `run --test` do not take the lock.

Prometheus textfiles stay at `submit.prom_path`. Before `condor_submit`, the process fetches the xrdhover binary when `$TCKESTREL_HOME/vendor/xrdhover/<version>/<arch>/xrdhover` is missing, and reads that file. `transfer_input_files` names it. The env file is `TCKESTREL_ENV`, or `tckestrel.env` in the campaign home when that variable is unset. Job stdout and stderr stay in the job directory, because that directory is the Condor initial directory. `file_list` in `links.csv` is `<source>__<dest>` relative to `prepare/`.

Keys the loader does not read are rejected. The error names the key. `plan` and `submit` are required sections. `payload`, `auth`, and `prepare` are optional. Copy [examples/controller.yaml](../examples/controller.yaml) and [examples/matrix.csv](../examples/matrix.csv) into the home under those names. Do not copy the home to cmscon or vocms059.

## Logging

The log level is not a YAML key. `tckestrel --log-level` overrides `TCKESTREL_LOG_LEVEL`. The default is `INFO`. `payload.xrd_loglevel` is still the job's `XRD_LOGLEVEL`.

```yaml
campaign_id: cern-fnal
matrix: matrix.csv
scitag: 196

plan:
  duration_s: 8000
  target_rate_gbps: 0.1
  read_size_bytes: 8000000
  max_session_bytes: 512000000

payload:
  xrdhover_version: "0.7.1"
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
  accounting_group: highprio
  accounting_group_user: <login>
  proxy:
    min_ttl_s: 25200
```

## Campaign

| Key | Required | Default | What it does |
|---|---|---|---|
| `campaign_id` | yes | | Name stamped on every Condor job (`TckestrelCampaign`) and used by `jobs` / `rm`. |
| `matrix` | yes | | `matrix.csv` in the home. Source×dest rates in Gbps. Rows are source CMS sites; columns are dest CMS sites (`+DESIRED_Sites`). Dest headers must be currently advertised `GLIDEIN_CMSSite` values: `condor_status -pool vocms0206.cern.ch -any -const 'mytype=="glidefactory"' -af GLIDEIN_CMSSite \| sort \| uniq`. `vocms0206` is factory ads, not `submit.condor_pool`. `0` / blank = no link. |
| `site_map` | no | | Path, resolved against the home, from a CMS site to the Rucio RSE when a job list has no `rse` column. |
| `scitag` | no | | Flow id on each XRootD open, `(expId << 6) \| activityId`, an integer from 65 through 65535. CMS Data Challenge is 196. Written to `job.json` as `scitag` and sent as `scitag.flow`. Omit the key to send none. |

Dest columns are advertised glidein sites (`GLIDEIN_CMSSite` on `glidefactory` ads). Query the CMS global collector (`vocms0206.cern.ch`), not `submit.condor_pool` (`vocms4100`). Source rows are Rucio disk sites (`site_map`). T3s and `T2_CH_CERN_{HLT,P2,P5}` advertise but are not WAN dests. `tckestrel run` reads those sources from the Rucio database and writes one LFN list per job. It stamps those LFNs with pinned `root://` PFNs and hands each job its own list.

## `prepare`

`prepare.datasets` is an optional list of rules. Each rule has `src_expression`, `dest_expression`, and `types`. The expressions are Rucio RSE expressions evaluated against the matrix sites. Each site stands for the disk RSE `prepare` would read, plus that RSE’s `rse_attr_map` rows.

`*` is every matrix site on that side. A bare token matches the CMS site, the disk RSE name, the `pnn` attribute, or a boolean RSE attribute whose value is true. `key=value`, `key>value`, and `key<value` use the attribute as stored. `|` is union, `&` is intersection, and `\` is complement. Operators run left to right. Parentheses group. Site names, RSE names, and `pnn` match ignoring case. Attribute values are case-sensitive. A rule side that matches no matrix site is an error.

`types` is a comma-separated list of data tiers, or a YAML list. A tier matches one whole LFN path segment, so `AOD` leaves `AODSIM` and `MINIAOD` out.

For each matrix pair, every rule whose source and dest sets contain that pair is a candidate. The winner is the candidate whose set sits inside every other candidate. Two candidates where neither set contains the other are an error, and the message names the pair and both expressions. A pair that no rule covers keeps every available file. With no `prepare.datasets` key, every pair does that.

Pairs that share a source and the same resolved data-tier list share one replica query. `links.csv` records the tiers in `datasets`. A data tier is the `types` value (`PREMIX`, `AOD`), one LFN path segment. It is not the CMS site attribute `tier=2` inside an RSE expression.

A running pass rewrites every cell's lists on disk one hour after the last rewrite. The hour is measured from the start of that pass. An edit does not trigger that rewrite. It prepares only the links it leaves short of files: a new link, a higher rate, longer jobs, or different data tiers. A link that leaves the matrix has its lists deleted, so a link that comes back is prepared from the catalog. A rewrite does not remove a job whose submitted file list can be read, and it does not edit a job already in the queue. Idle, running, transferring, held, and suspended jobs keep the list they were submitted with. A queued job whose `files_<index>.txt` is missing or unreadable is marked for removal before prepare. That source stays unprepared, and the index is not submitted, until a later pass's queue query no longer lists the job. Removed still counts as listed. Once the job has left the queue, the source is prepared and the tick submits the index when it is still below `X`. If that remove fails, or the schedd marks fewer jobs than were requested, the source is left unprepared and the hourly rewrite stays due. The new lists do not reuse an LFN from that submitted list. The new `job_N.csv` is what the next submit of that index reads. When the catalog cannot fill a cell, every cell of that source keeps the lists it has until the next hourly rewrite, because cells of one source share files. The other sources are rewritten. A cell without enough lists on disk is still prepared on every pass. A pass whose adopted rules select a different data-tier list deletes `job_*.csv` for that pair and prepares it again.

## `plan`

Used by `tckestrel run`, which walks the plan. `run --dry-run` prints the same cells and exits. The matrix cell rate `R` (Gbps) is the link size. `target_rate_gbps` is the per-job token bucket. It is a campaign setting. It is not `R / X` and it is not an overshoot.

`tckestrel run` queries the Rucio database and writes `prepare/<source>__<dest>/job_N.csv`. Each file is one job's LFNs. The plan reads those files.

Paced (`target_rate_gbps` > 0):

```text
X = R / target_rate_gbps
```

`R` must be a positive integer multiple of `target_rate_gbps` (tolerance `1e-6`). Each job’s token bucket refills at exactly `target_rate_gbps`. `X` jobs sum to `R`. CERN→FNAL at 10 Gbps and 0.1 Gbps is 100 jobs. `job.json` `target_rate` is that rate as an SI bit string (`0.1` → `"100Mbps"`). Prepare must have written at least `X` job lists for that cell.

`plan.rate_sets` replaces that single rate. Each key except `rest` is an exclusive upper bound in Gbps: a cell smaller than the bound uses that set, and the smallest such bound wins. A cell that is not smaller than any bound uses `rest`. `rest` is required. A set is a number, a list of numbers, or a comma-separated string (`0.4,0.1`).

```yaml
rate_sets:
  10: [0.4, 0.1]
  100: [1, 0.4, 0.2, 0.1]
  rest: [2]
```

```text
n = floor(R / sum(set))
```

Each rate in the set gets `n` jobs, in the order written. The leftover Gbps is more jobs at the smallest rate in the set, and it must be an integer multiple of that rate. Indexes follow that order: the `n` copies of each rate, then the extra copies of the smallest. A 9.2 Gbps cell under the 10 Gbps set above is 18 jobs at 0.4 and 20 at 0.1. A 100 Gbps cell uses `rest` and is 50 jobs at 2. Every job runs `plan.duration_s` as its base. A 0.4 Gbps job gets four times the bytes of a 0.1 Gbps job so both stay busy for that base. Jobs of one rate still spread across 30 minutes, and each later index gets the bytes for its longer time. `target_rate_gbps: 0` cannot be combined with `rate_sets`. When `rate_sets` is set, `target_rate_gbps` does not size the jobs. The proxy floor is `duration_s + 1800 + 300`.

The bucket starts with one `read_size` of credit and can bank twenty seconds (`20 × target_rate_gbps × 1e9 / 8` bytes). At 0.1 Gbps and a 16 MiB read that is 12,500,000 bytes/s, a 16,777,216 byte start, and a 250,000,000 byte cap. The first read goes immediately. The steady pace is one read every 1.34 s. A stall shorter than twenty seconds is spent later as a spike. A read larger than the cap cannot be acquired.

Uncapped (`target_rate_gbps: 0`):

```text
target_rate = "0"
X = number of complete 100 GB job lists prepare wrote for that cell
```

Prepare keeps pulling files for a source, in matrix order, until a list cannot reach 100 GB. `plan.duration_s` is the wall for those lists. It does not change their size. That partial tail is unused. A cell with no complete list cannot be planned. There is no jobs knob. Cells that share a source take the remaining lists in matrix order.

Each paced job receives its own files. The byte target is `round(rate_gbps * 1e9 * duration / 8)` at the rate assigned to that index, including the extra minutes on a later index. A rate of 0 still receives `100_000_000_000` bytes (`SLICE_BYTES`). No other job receives those files. A rewrite leaves every LFN in the submitted `files_<index>.txt` of a job still in the queue (Idle, Running, Transferring, Held, or Suspended) with that job. Those LFNs are not written into another index. A queued job whose file list is missing or unreadable is marked for removal. That source is not prepared, and the index is not submitted, while the queue still lists the job. A remove that marks fewer jobs than were requested leaves that source unprepared. A completed job no longer holds its files.

### Derived values

`plan.duration_s` is the base run length. The rest are not YAML keys. The loader computes them from `duration_s`, the rate assigned to each index, and the job lists.

```text
X = R / target_rate_gbps                         # target_rate_gbps > 0, no rate_sets
X = floor(R / sum(set)) of each rate, plus leftover / min(set)
                                                 # rate_sets
X = count of complete 100 GB job lists           # target_rate_gbps = 0
job_rate_gbps = target_rate_gbps                 # 0 when uncapped; one rate per index with rate_sets
cell_hold_gbps = sum of the job rates           # equals R when paced
wall_s = duration_s                              # the configured base
duration = duration_s                            # one job, or index 0 of a rate group
duration = duration_s + k * 1800 / (n - 1)       # index k of n jobs at that rate
bytes = round(job_rate_gbps * 1e9 * duration / 8)  # paced
bytes = 100_000_000_000                          # target_rate_gbps = 0
MaxWallTimeMins = max(1, ceil(duration / 60))
cell_room = X - idle
dest_ceiling = sum of X at that dest
campaign_ceiling = sum of X in the campaign
```

`X` is the number of Condor jobs for that cell. It is not xrdhover `max_inflight` (how many of those opens run at once; the JSON writes 16).

| Key | Required | Default | What it does |
|---|---|---|---|
| `duration_s` | yes | | Base run length, seconds. Integer ≥ 1. No default. A paced job's list is `round(assigned_rate * 1e9 * duration / 8)`, using the rate `rate_sets` assigned to that index. A rate of 0 keeps 100 GB lists and uses this only as the wall. |
| `target_rate_gbps` | no | `0.1` | Per-job token bucket, Gbps, when `rate_sets` is omitted. `0` writes `target_rate: "0"` and takes `X` from the prepared 100 GB lists. Must be ≥ 0. |
| `rate_sets` | no | omitted | Bands of job rates. A cell smaller than a key uses that set; `rest` is every other cell. Equal counts of the set, then more jobs at its smallest rate. Each index is sized from the rate this set assigned to it. |
| `read_size_bytes` | no | `8000000` (8 MB) | One XRootD `Read()` (`read_pattern.read_size`). Max 16 MiB. |
| `max_session_bytes` | no | `512000000` (512 MB) | Bytes of one Open..Close (`read_pattern.max_session_bytes`). Must be ≥ 1. `0` and `"auto"` are invalid values of this key. |

Each job carries the rate it was submitted with, as `TckestrelRateGbps` in the queue. Every pass compares that with the rate its index has now, and replaces only the jobs that differ. It does not matter whether the change came from `target_rate_gbps`, `rate_sets`, or the matrix. The pass submits the new jobs, each into `run/jobs/<source>__<dest>/<index>/<generation>/`, then runs `condor_rm` on the old ones and logs `reason=rate`. If a submit fails partway, the old jobs stay and the next pass submits only what is missing. `tckestrel diff` prints how many jobs an edit replaces.

A job keeps its old rate while its index has no file list to submit. An index whose file list could not be read is not submitted until that job has left the queue. A link stopped for setup keeps the jobs it has. `run/loop_state.json` holds no rates, so losing that file replaces nothing.

Changing `duration_s` changes every paced list. A rate change or a duration change is a new snapshot, so the next pass rewrites the lists. The pass also rewrites them one hour after the last rewrite.

## `payload`

`tckestrel run` fetches the binary when it submits. The WN glidein does not provide `libXrdCl.so.6`; `run_xrdhover.sh` takes `LD_LIBRARY_PATH` from scram runtime of `cmssw`. Fetched `linux-amd64` is an AlmaLinux 9 binary — do not cache an el10 tarball under that name.

| Key | Required | Default | What it does |
|---|---|---|---|
| `xrdhover_version` | no | `latest` | GitHub release tag (`latest` or a version; a leading `v` is stripped). The file is `$TCKESTREL_HOME/vendor/xrdhover/<version>/<arch>/xrdhover`. |
| `cmssw` | no | `CMSSW_20_1_0_pre2` | CVMFS release whose scram `LD_LIBRARY_PATH` supplies `libXrdCl.so.6`. 15.x–20.0 still ship XRootD 5. |
| `required_os` | no | `rhel9` | Condor `+REQUIRED_OS`. Must match `cmssw` (`el9_*` → `rhel9`) and the payload ABI. |
| `xrd_loglevel` | no | unset (XrdCl default) | JDL `environment` `XRD_LOGLEVEL` (`Dump` / `Debug` / `Info` / `Warning` / `Error`). `Debug` for FNAL Auth failed. Wrapper also prints `voms-proxy-info --all` on the WN. |

## `submit`

Used by `tckestrel run` and `tckestrel jobs`. `run --test` uses the same pool and schedd for its condor query. `condor_pool` is a collector (`condor_submit -pool`). It is not a schedd. Do not set `condor_schedd: vocms4100.cern.ch`. Matchmaking lives under `submit.requirements` so `condor_submit` does not copy the submit-host Arch (aarch64 on Fedora ARM).

| Key | Required | Default | What it does |
|---|---|---|---|
| `backend` | no | `condor` | Job scheduler. `condor` is the only supported value. An unknown value fails while loading the YAML. |
| `prom_path` | yes | | node_exporter textfile directory on the schedd. Copied to `metrics.prom_path`. Each job puts `xrdhover_{run_id}__{token}__{index}.prom` there (`token` encodes the campaign id, `_` as `_u` and `/` as `_s`; an id with neither is unchanged), and the loop reads those files for achieved rate, errors, and bytes. The loop also writes `tckestrel.prom` and `tckestrel_loop_<campaign_id>.prom` there. [monitoring.md](monitoring.md). |
| `snapshot_interval_s` | no | `30` | How often xrdhover snapshots (`metrics.interval`) and puts the `.prom` file. The loop writes its own `.prom` files at the end of each pass, then sleeps 60 seconds. |
| `condor_pool` | no | unset (local schedd) | Collector host for `-pool`. |
| `condor_schedd` | no | unset | Schedd name. Submit, query, and remove use `-name`. |
| `spool` | no | `false` | `condor_submit -spool`. Set it when the job directory is on another machine. The schedd cannot read that disk. On vocms059 the directory is `/home/grid/rchauhan` and this stays false. Requires `condor_schedd`. |
| `keep_claim_idle_s` | no | `600` | Seconds the schedd holds the slot after exit for a matching follow-on. `0` disables. CMS pilots may still die after one job. |
| `requirements` | no | defaults below | Mapping of matchmaking pins. |

### `submit.requirements`

| Key | Required | Default | What it does |
|---|---|---|---|
| `arch` | no | `X86_64` | Condor `TARGET.Arch`. `X86_64` or `aarch64` (`x86_64` / `amd64` / `linux-amd64` / `arm64` / `linux-aarch64` accepted). Also selects the xrdhover artifact (`linux-amd64` / `linux-aarch64`). CMS glideins are `X86_64`. |
| `opsys` | no | `LINUX` | Condor `TARGET.OpSys`. Only `LINUX` (`Linux` / `linux` accepted). The same expression also requires `TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites`, so the slot has to be the matrix dest. |
| `cpus` | no | `1` | Condor `request_cpus`. |
| `memory_mb` | no | `1024` | Condor `request_memory`. |
| `disk_mb` | no | `2048` | Condor `request_disk`. |

### Job backend

`submit.backend` selects the scheduler. The only supported value is `condor`. An unknown value fails while loading the YAML, before the process starts. The default is `condor`, so a controller that omits the key stays on HTCondor.

`tckestrel run`, `jobs`, and `rm` talk to `tckestrel.scheduler.JobBackend`. The adapter is `tckestrel.backends.condor`. `open_backend` imports that module.

| Method | What it does |
|---|---|
| `submit_many(specs)` | Land one chunk from `run/batches/<source>__<dest>__<directory>__<id>.sub`. `<id>` is a short hash of that slot's resolved directory. Returns `cluster.0` through `cluster.(N-1)` in row order. |
| `query` / `history` | Jobs for a campaign, optional source and dest. |
| `remove` | Remove every job in the campaign (optional source and dest). |
| `remove_jobs(ids)` | Remove specific job ids. |

`JobSpec` is the workload (executable, job dir, payload, campaign labels, resources, wall time, proxy). Condor matchmaking (`arch`, `opsys`, `required_os`, `keep_claim_idle_s`, `accounting_group`, `accounting_group_user`, event log) is on that spec. Only the HTCondor adapter reads it.

`JobRecord.id` is the backend key. A job in the queue is Idle, Running, Transferring, Held, or Suspended. Completed is not a slot: it is a job that failed early, which the submit file keeps in the queue for 15 minutes. Removed is not a state the loop holds: Condor JobStatus 3 means the schedd is finishing a delete. Rate, byte, session, hold, exit, and actual-site fields are optional.

The HTCondor adapter writes `run/batches/<source>__<dest>__<directory>__<id>.sub` and a row file, then runs site `condor_submit` once per chunk of 200 slots. `<id>` is a short hash of the chunk's first slot directory, so two directories with the same leaf keep two files. The chunk size is fixed in code. Each row is one slot. `initialdir` is that slot's generation directory (`$(idir)`). `+DESIRED_Sites`, `+TckestrelSource`, `+TckestrelDest`, `+TckestrelRunId`, `+TckestrelJobId`, `+MaxWallTimeMins`, and `TCKESTREL_INDEX` come from the row. `executable` is `$(idir)/run_xrdhover.sh`. `transfer_input_files` is `job.json`, `files_$(idx).txt`, and `stamp_proc.py`, which condor_submit opens in that `initialdir`, plus the shared payload. Log names still use `$(Cluster)` and `$(Process)`. A submit reports one line, `N job(s) submitted to cluster C`, and the job ids are `C.0` through `C.(N-1)` in row order. It fills hold, exit, and site fields from the schedd, including `MachineAttrGLIDEIN_CMSSite0` and `RemoteHost` (`slotN@host`; `tckestrel jobs` and `tckestrel_jobs_on_worker` count hostnames). Achieved rate, errors, and bytes come from `xrdhover_{job_id}.prom`. `submit.condor_pool` is `-pool`. `submit.condor_schedd` is `-name`. `submit.spool` adds `-spool`.

## `auth`

Two independent credentials. Do not mix them.

- **Condor client** (schedd / collector): `_condor_SEC_TOKEN_DIRECTORY` and `_condor_SEC_CLIENT_AUTHENTICATION_METHODS` in the env file. Not a YAML key. On the schedd host, leave them unset so the host Condor config authenticates the submit. Setting them forces IDTOKENS.
- **xrdhover / storage**: `X509_USER_PROXY`, or `voms-proxy-info --path` when that variable is unset. That path is written as JDL `x509userproxy` so the worker can read it. The time-left check reads the certificate with `openssl`, and its VOMS attributes with `voms-proxy-info -actimeleft` when that is installed. `job.json` is always `auth.mode: x509`. Storage tokens are not implemented.
- **Rucio database**: `TCKESTREL_ENV`, or `tckestrel.env` in the campaign home. The file is gitignored. [deploy/tckestrel.env.example](../deploy/tckestrel.env.example) lists the names. A variable already in the environment wins.

Submit fails when `X509_USER_PROXY` is not a file after that lookup, even when Condor uses IDTOKENS. `auth.proxy` does not turn that transfer on or off.

| Key | Required | Default | What it does |
|---|---|---|---|
| `accounting_group` | no | unset | Condor accounting group. A name with no dot is submitted as `accounting_group = <name>` together with `accounting_group_user`. `condor_submit` then sets `AccountingGroup` to `<name>.<user>`, so `highprio` with user `rchauhan` runs in the `highprio` group. Pinning `+AccountingGroup` to the bare name leaves the submitter `highprio@cms` in accounting group `<none>`. A name that already contains a dot is submitted unchanged, and `accounting_group_user` must be omitted. |
| `accounting_group_user` | yes, when `accounting_group` has no dot | unset | Condor `accounting_group_user`. Written next to a group name that has no dot. `condor_submit` composes `AccountingGroup` as `<accounting_group>.<accounting_group_user>`. |
| `proxy` | no | omitted | Mapping for xrdhover storage-proxy TTL. The proxy **file** is always `X509_USER_PROXY`. |
| `proxy.min_ttl_s` | yes, if `proxy:` is set | | Time the storage proxy must still be good for when a job is submitted. Without `proxy:` it is `duration_s + 1800 + 300` s. Must be ≥ `duration_s + 1800 + 300` s. The extra 1800 s is the longest duration jitter. |

## The pass

`tckestrel run` walks the adopted matrix. `n_target` is `X`. Indexes are `0 .. X-1`. Idle, Running, Transferring, Suspended, and Held occupy an index. Suspended still holds its slot, so it counts as in flight. Held occupies the index and does not. A refill submits every free index on that pass, and never an index ≥ `X`. The next submit of an index reads the `job_N.csv` on disk and starts again at the first file. Prepare rewrites that file on disk once an hour, so a later submit can get a new list. That rewrite does not remove a job whose submitted file list can be read, and it does not change a job already in the queue. A queued job whose `files_<index>.txt` is missing or unreadable is marked for removal before prepare. The tick submits that index again only after the job has left the queue, and only when the index is still below `X`. An edit that lowers `X` does not submit an index that is now at or above `X`. The pass reads the queue after it takes `prepare.lock`, so a submit still holding that lock is reserved before any list is replaced. The tick does not edit a running job’s `target_rate`. A job whose rate differs from its index's rate is replaced on that pass ([rates](#plan)). An index marked because its list could not be read waits until that job has left. A link whose jobs fail in setup is stopped for a while (below). It does not add jobs past `X` when the achieved rate is low. A refill waits with `reason=errors` while the link's error count is rising and more than half of its reporting jobs have more failed than completed sessions. Errors from fewer jobs do not hold it.

Ceilings are `X - idle` for the cell, the sum of `X` at that dest, and the sum of `X` in the campaign.

`tckestrel run` finishes a pass, sleeps 60 seconds, and starts the next pass. A long pass still sleeps 60 seconds. State is stored in `run/loop_state.json`. The campaign event log is `run/condor.log`. A job directory is `run/jobs/<source>__<dest>/<index>/<generation>/`. Each submit takes the next generation. A job already queued keeps the directory it was submitted with.

The hourly rewrite of the lists also cleans `run/`. It deletes job directories and batch files that are more than a day old, except the directory of any job the schedd still lists. Copy a job's logs elsewhere to keep them longer. `condor.log` becomes `condor.log.1` when it passes 200 MB, and the previous `condor.log.1` is dropped. These limits are fixed in code.

A pass that fails does not end the process. A Condor command, the Rucio database, or the disk can fail for a while. The pass logs `pass failed (N in a row)` with the error, and the next one starts after the same 60 seconds from a new queue query. Jobs already queued keep running, and a chunk that reached the schedd before the failure is not submitted again. An unexpected error also logs its traceback. `run/last_pass.json` holds the last result, `tckestrel status` prints it, and `tckestrel_loop_failed_passes` counts it. Only a start that cannot read a valid campaign, or a second `tckestrel run`, exits.

One link that fails does not stop the others. When its job files, its lists, or its rows in the submit file cannot be written, the pass logs the link and the error, sets `reason=submit-failed`, and submits the other links. A failed `condor_rm` is logged the same way, and those jobs keep their indexes. A job with an old rate stays until the job for its index is submitted. When `condor_submit` refuses a chunk, every link in that chunk waits for the next pass, because some of the jobs may have been queued. The pass still counts as failed, and its error names the link, or the number of links. A Condor command that is stopped as stuck ends the pass at once.

A pass that has jobs to submit first reads the end of the certificate in `X509_USER_PROXY` with `openssl`, and the end of its VOMS attributes when `voms-proxy-info` is installed. If either is sooner than `auth.proxy.min_ttl_s`, the pass fails with the hours left and submits nothing. Queued jobs stay. A renewed file is read on the next pass.

A Condor command that does not finish is stopped: after 900 seconds for `condor_submit` and 300 for the others. The jobs of a stopped submit may or may not be queued, and the next queue query settles it. One database call is limited to 30 minutes. These limits are fixed in code.

`state`, `reason`, and how an edit is adopted are described in [Changing a running campaign](#changing-a-running-campaign). `running` submits every free index, prepares lists the adopted matrix is still short of, rewrites every list one hour after the last rewrite, and prepares again when `prepare.datasets` selects a different data-tier list. `paused` leaves the queue unchanged. `stopped` logs each matrix cell with `reason=stopped` and `remove` set to the jobs still in the queue, then runs `condor_rm` for the campaign when that queue is not empty. A failed queue query still runs that `condor_rm` and logs the failure instead of a cell line. A later pass logs the same cells with `remove=0` and leaves the process running. `condor_rm` exiting with `Couldn't find/remove all jobs` is an empty queue only after a query with the same constraint returns no jobs. A job that still matches stays an error.

A job fails in setup when it exits 2 or 127, ends in under 90 s with nothing read, or is held for `libXrdCl`, `GLIBC_`, `GLIBCXX_`, or `libssl`. The submit file keeps such a job in the queue as Completed for 15 minutes (`leave_in_queue`), so every pass sees it. One such job costs one job: its index is submitted again on the next pass. An index with three setup failures in 15 minutes waits, and the link logs `reason=setup-wait` when only such indexes are missing.

A link stops when its setup failures of the last 15 minutes cover all of these:

- at least three indexes, or every index of a smaller link;
- more workers than the ones where a job of the link started in that time and is still running;
- at least three workers, or ten failures.

| `reason` | What the pass does |
|---|---|
| `setup` | For 15 minutes it submits nothing and removes the Idle jobs. Running jobs stay. |
| `setup-probe` | Then it keeps three test jobs in the queue. The first one that runs for 90 s ends the stop, and the same pass refills the link. Three failures start the 15 minutes again. |

`tckestrel status` shows the failure, how many jobs and workers it hit, and the minutes until the next probe. An edit does not shorten the wait. These numbers are fixed in code.

A job that has been Held for 15 minutes is removed, and its index is submitted on the next pass. The pass logs how many it removed and the hold reason. A job that someone held with `condor_hold` stays.

A low chirp rate does not remove a Running job. A completed index is free on the next tick, except after exit 3 or repeated setup failures.

xrdhover exits 3 when it has read nothing for ten minutes, so the source or the file list is the likely cause. The submit file keeps such a job in the queue as Completed for 15 minutes (`leave_in_queue`), and its index is not submitted again until then. The link logs `reason=no-reads` when only such indexes are missing. The other indexes are not affected. The 15 minutes are fixed in code.

Requirements already require `TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites`, so a matched job is at the matrix dest.
