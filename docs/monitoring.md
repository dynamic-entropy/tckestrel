# Monitoring

Campaign metrics are files on the schedd. node_exporter
on that host reads them and serves them on `:9100` with the host metrics.
An external Prometheus server scrapes that port. Grafana reads that
Prometheus.

Puppet creates the directory and turns the textfile collector on. The class
is `hg_vocmsglidein::crabschedd::node_exporter_textfile`, only on the schedd,
and only for Data Challenge 2027. There is no separate metrics host.
CMS monitoring scrapes vocms059 port 9100 and labels that target `job=si`.

## Path

```mermaid
flowchart LR
  subgraph wn [Worker node]
    xrdhover[xrdhover snapshot]
  end
  subgraph schedd [schedd]
    prom["textfile directory"]
    loop[tckestrel run]
    node[node_exporter :9100]
  end
  subgraph outside [Outside the schedd]
    prometheus[External Prometheus]
    grafana[Grafana]
  end
  xrdhover -->|condor_chirp put| prom
  prom --> loop
  loop -->|tckestrel.prom and tckestrel_loop_*.prom| prom
  prom --> node
  node -->|scrape :9100| prometheus
  prometheus --> grafana
```

The control loop reads `xrdhover_{job_id}.prom` on the schedd. Grafana reads
the same files after Prometheus scrapes node_exporter. The loop does not
query Prometheus, and it does not read rate ClassAds.

`submit.prom_path` in the campaign YAML is the textfile directory. It is
required. That string is copied into each job as `metrics.prom_path`.
xrdhover strips a trailing slash and writes `xrdhover_{job_id}.prom`
there. `job_id` is `{run_id}__{token}__{index}`. `token` encodes the
campaign id: `_` is written `_u` and `/` is written `_s`. An id with
neither character is unchanged, so a file already on disk keeps its name.
The schedd shadow creates the file as the job owner.

`tckestrel run` writes `tckestrel.prom` and
`tckestrel_loop_<campaign_id>.prom` in the same directory, from the machine
it runs on. That machine has to be the schedd. A process on the laptop
cannot see this path.

## What the directory holds

node_exporter reads regular files in this directory whose names end in
`.prom`. It does not walk subdirectories. One running FNAL-to-CERN cell
with N = 200 looks like this:

```text
<textfile directory>/                         <owner>:zh  0755
├── xrdhover_T1_US_FNAL__T2_CH_CERN__0.prom
├── xrdhover_T1_US_FNAL__T2_CH_CERN__1.prom
├── ...
├── xrdhover_T1_US_FNAL__T2_CH_CERN__199.prom
├── tckestrel.prom
├── tckestrel_loop_<campaign_id>.prom
└── tckestrel_health_<campaign_id>.prom
```

| File | Who writes it | Scraped |
| --- | --- | --- |
| `xrdhover_{job_id}.prom` | The worker, via `condor_chirp put`, every snapshot | Yes. One job's `xrdhover_*` exposition. `job_id` is `{run_id}__{campaign_id}__{index}`. |
| `tckestrel.prom` | `tckestrel run`, each tick, from the live queue | Yes. Job counts, one `tckestrel_job_running` series per Running job, worker nodes, slot CPU, memory, disk, holds. |
| `tckestrel_loop_<campaign_id>.prom` | `tckestrel run`, each tick | Yes. Planned N, idle, running, achieved Gbps, submits. The campaign id uses the same token as `job_id`. |
| `tckestrel_health_<campaign_id>.prom` | `tckestrel run`, each pass, failed ones too | Yes. `tckestrel_loop_failed_passes` is how many passes in a row have failed, and `tckestrel_loop_last_success_timestamp_seconds` is when one last finished. The two files above keep their last good values while passes fail, so alert on this one: `time() - tckestrel_loop_last_success_timestamp_seconds > 900` also covers a stopped process. |
| `*.prom.tmp`, `*.pid`, `*.log` | Local writers beside the prom file | No. The collector only reads names ending in `.prom`. |

`run_id` is the link, `{source}__{dest}`, shared by every job on that cell.
Prometheus label `src_dst` is that string. `job_id` is
`{run_id}__{campaign_id}__{index}`, so the N jobs stay separate series and
a second campaign on the same link has a different file. `job_id` already
starts with `run_id`, so the link appears once. `tckestrel.prom` is one
file per schedd directory. A second loop writing that directory replaces
it. The loop file is per campaign.

A clean exit leaves the xrdhover file. The next pass deletes a file whose
name carries this campaign's token when that job id is no longer in the
queue. A file with another campaign's token stays, including on the same
link. The freshness window below drops a stale file from Grafana after
120 seconds.

The schedd cron deletes directories at depth 2 under the grid home whose
ctime is older than 45 days. When the textfile directory sits at that
depth, a stretch without a created or removed filename removes it, files
included. Puppet recreates the empty directory on the next run.

## Permissions

The directory is owned by the submitting account, group `zh`, mode `0755`.
That account is not in `zh`, and the schedd grid home is group-writable by
`zh`, so Puppet creates the account's directory and the textfile directory
under it. node_exporter runs as root and can read that mode.

node_exporter skips a file whose mode is group- or world-writable. `0644`
and `0600` are exported. `0664` and `0666` are ignored, with a log line,
for as long as the mode stays open. The directory mode does not set the
file mode. A writer with umask `002` still produces `0664`.

## One snapshot

```mermaid
sequenceDiagram
  participant x as xrdhover
  participant s as schedd
  participant n as node_exporter
  participant p as Prometheus
  x->>s: put xrdhover_*.prom
  Note over s: tckestrel run reads that file
  n->>s: read *.prom on each scrape
  p->>n: GET :9100/metrics
```

The xrdhover timer waits until the `.prom` put finishes, then sleeps
`submit.snapshot_interval_s`. That value defaults to 30 seconds. One
`condor_chirp put` can block for up to 10 seconds. `tckestrel run` writes both of its `.prom`
files at the end of a pass, then sleeps 60 seconds before the next pass.

The `.prom` lines carry no timestamps. node_exporter stamps each series
with the file mtime. A later scrape of an unchanged file repeats that
timestamp, so Prometheus does not gain a new xrdhover sample between puts.
The scrape interval is the external Prometheus server's. It does not
choose how often xrdhover measures.

Labels inside an xrdhover file are `src_dst`, `job_id`, `host`, `target`,
`endpoint`, `source`, and `dest`. There is no `job` label in the file.
Prometheus adds `job` and `instance` from the scrape configuration. CMS
monitoring labels the vocms059 scrape `job=si`. The checked-in dashboards
default the `job` variable to `si`.

## Grafana

Import the JSON, then pick the Prometheus that scrapes the schedd `:9100`.

| Dashboard | Series |
| --- | --- |
| [xrdhover-dc27.json](https://github.com/dynamic-entropy/xrdhover/blob/master/dashboards/xrdhover-dc27.json) | Link hold: achieved vs target, errors, latency means, FileSessions. Sums `job_id` away. `source` and `dest` are independent multi-selects. |
| [xrdhover-dc27-per-job.json](https://github.com/dynamic-entropy/xrdhover/blob/master/dashboards/xrdhover-dc27-per-job.json) | One series per `job_id`. The same `source` and `dest` multi-selects, then `host` and `job_id`. |
| [tckestrel-dc27.json](../dashboards/tckestrel-dc27.json) | `tckestrel_*` inventory and `tckestrel_loop_*` decisions. `source` and `dest` filter the job counts, the loop, and the worker and usage series. Hold-reason and the requested CPU, memory, and disk gauges stay on the campaign. |

The three dashboards share a **Bin** dropdown (Auto, 1m, 5m, 15m, default Auto). Auto's floor is 1 minute. Fleet time series average each line over that step, sampling every 30 seconds inside the bin. A Prometheus that keeps both ends of a range puts three samples in a 1-minute bin at a 30-second step. Prometheus 3 leaves the left edge out, so that bin has two. The fleet achieved stack divides by the count of its own samples. Stats stay on the latest sample. The xrdhover 2-minute rate window and the 120-second freshness join stay inside that fleet average. The per-job board evaluates the join at the bin step. A chirp older than 120 seconds is left out, and that series is 0 for the rest of the visible range. Stats drop at 120 seconds.

Gauge panels keep a group whose `xrdhover_push_time_seconds` is younger
than 120 seconds. Both the gauge and the push time use
`last_over_time(...[2m])`. 120 seconds is two missed 30-second chirps plus
one scrape. A series that fails that check draws 0 for the rest of the
visible range. The controller board keeps series whose sample time
is the newest `tckestrel_jobs` or `tckestrel_loop_submits_per_minute`
timestamp in the visible range. A worker or job that a newer snapshot
omits drops out. Samples from before the range stay out. An unchanged
file repeats its mtime, so that timestamp still matches and the count
shows after the five-minute lookback. Stats use calc **last** on that
snapshot, and `or vector(0)` when it is empty. How often samples arrive: [One snapshot](#one-snapshot).
Panel definitions: [xrdhover dashboards](https://github.com/dynamic-entropy/xrdhover/blob/master/dashboards/README.md).

## Check

On the schedd, after Puppet:

```sh
systemctl cat node_exporter.service
curl -s localhost:9100/metrics | grep -E '^(xrdhover_|tckestrel_|node_textfile_)'
```

`systemctl cat` shows the drop-in and
`--collector.textfile.directory` set to the textfile directory.
`node_textfile_scrape_error` is `0` when the directory is readable and
every `*.prom` file parsed. An empty `xrdhover_` / `tckestrel_` result
means no accepted file is in the directory yet.

```sh
grep prom_path "$TCKESTREL_HOME/controller.yaml"
ls -la <textfile directory>/xrdhover_*.prom
```

The loop reads those files. The first sample appears within one snapshot
after the job is Running.

## Troubleshooting

| What you see | What to check |
| --- | --- |
| No `xrdhover_*.prom` while the job is Running | `want_io_proxy = true` in the JDL. `condor_chirp` on the worker. `{job_dir}/logs/` for `chirp:`. |
| Files exist, `:9100` has no `xrdhover_` series | File mode. `0664` and `0666` are skipped. `node_textfile_scrape_error` and the node_exporter log. |
| `tckestrel jobs` shows `-` for achieved while the job is Running | The `.prom` file is missing, unreadable, cut short, or has no `xrdhover_achieved_rate_bytes` line. `want_io_proxy` is what lets `condor_chirp put` write it. |
| `tckestrel.prom` missing | `tckestrel run` is running on the schedd, and `submit.prom_path` is this directory. |
| Job Completed in seconds, no `results/` | Setup (`libXrdCl`, the wrapper). Not a collector failure. The job stays in `condor_q` for 15 minutes; `tckestrel status` shows a stopped link. [Worker environment](condor.md#worker-environment). |
| Dashboard panels empty | The Prometheus datasource is CMS monitoring, and the dashboard `job` variable is `si`. |
