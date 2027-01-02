# Monitoring

XrdHover jobs push Prometheus text files to the submit host, because worker nodes behind site firewalls cannot be scraped. node_exporter exposes those files alongside TCKestrel’s own queue and control-loop metrics.

## Metrics path

1. XrdHover writes a snapshot of its counters every 30 seconds.
2. `condor_chirp` copies the snapshot to the submit host over the job’s existing HTCondor connection.
3. node_exporter’s textfile collector exposes the directory, and Prometheus scrapes it.
4. TCKestrel reads the same files directly and has no dependency on Prometheus.

Snapshots run on a separate thread with a 10-second limit per upload, so a blocked `condor_chirp` does not stall reads.

## Key metrics

| Quantity | Metric |
| --- | --- |
| Job throughput against target | `xrdhover_achieved_rate_bytes`, `xrdhover_target_rate_bytes` |
| Current throughput | `rate(xrdhover_bytes_read_total[2m])` |
| Source latency | `rate(xrdhover_open_seconds_sum[2m]) / rate(xrdhover_open_seconds_count[2m])`; likewise `xrdhover_ttfb_seconds` |
| Job population against plan | `tckestrel_loop_inflight`, `tckestrel_loop_n_target` |
| Jobs awaiting a slot | `tckestrel_loop_idle` |
| Decision of the last pass, per link | `tckestrel_loop_reason` |
| Rejected configuration | `tckestrel_loop_config_rejected` |

`xrdhover_achieved_rate_bytes` is the mean since job start and responds slowly to change; use the byte counter for current throughput. If all planned jobs are running but throughput is low, examine the source and the network. A high idle count points to slot availability at the destination.

## Controller liveness alert

Metric files keep their last values when the controller stops, so a dashboard can look healthy after the process has died. Alert on the age of the last successful pass:

```text
time() - tckestrel_loop_last_success_timestamp_seconds > 1800
  or absent(tckestrel_loop_last_success_timestamp_seconds{campaign_id="demo"})
```

The first term covers a terminated controller and one whose passes fail repeatedly. The second covers a campaign that has never completed a pass, which exports no timestamp, and a submit host that Prometheus cannot reach. Replace `demo` with the campaign ID. A single `condor_submit` may take up to 15 minutes before it times out, so a threshold near 900 seconds can fire during a slow but successful pass.

## Staleness

A terminated job’s metrics file remains until a later pass deletes it, and its last rate would otherwise still count toward the link. The dashboards exclude jobs whose last snapshot is more than 120 seconds old, which tolerates a few missed 30-second uploads. The timestamp comes from the worker’s clock, so a worker running more than two minutes behind disappears from the dashboards even while it is reading.

## Dashboards

| Dashboard | Content |
| --- | --- |
| [Links](https://github.com/dynamic-entropy/xrdhover/blob/v0.7.1/dashboards/xrdhover-dc27.json) | Achieved and target throughput, errors and latency per link |
| [Jobs](https://github.com/dynamic-entropy/xrdhover/blob/v0.7.1/dashboards/xrdhover-dc27-per-job.json) | Per-job series for locating outliers |
| [Controller](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/dashboards/tckestrel-dc27.json) | Queue state, control decisions and resource use |

Import the JSON into Grafana and set the `job` variable to the name of your Prometheus scrape job. The [monitoring notes](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/docs/monitoring.md) cover permissions and file layout.
