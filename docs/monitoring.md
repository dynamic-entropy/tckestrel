# Monitoring

Jobs run behind other sites’ firewalls, so Prometheus can’t reach them. Each job sends its metrics home instead.

1. Every 30 seconds XrdHover writes its counters to a small text file.
2. HTCondor’s `condor_chirp` copies the file to the submit host, over the connection the job already has.
3. node_exporter serves every file in that directory, and Prometheus scrapes it.
4. TCKestrel reads the same files directly. It doesn’t depend on Prometheus.

A failed upload can’t hold up the reads. Snapshots have their own thread, and each upload is stopped after 10 seconds.

## Questions to ask

| Question | Metric |
| --- | --- |
| Is a job reading at its planned rate? | `xrdhover_achieved_rate_bytes` against `xrdhover_target_rate_bytes` |
| How much data has moved? | `rate(xrdhover_bytes_read_total[2m])` |
| Is the source slow to answer? | `xrdhover_open_seconds`, `xrdhover_ttfb_seconds` |
| Are all planned jobs there? | `tckestrel_loop_inflight` against `tckestrel_loop_n_target` |
| Are they waiting for a machine? | `tckestrel_loop_idle` |
| Why is a link not being refilled? | `tckestrel_loop_reason` |
| Was my edit rejected? | `tckestrel_loop_config_rejected` |

`xrdhover_achieved_rate_bytes` is an average since the job started, so it’s slow to show a recent change. Use the byte counter to see what’s happening now.

Comparing those rows tells you where to look. All jobs running but slow points to the network or the source. Many idle jobs point to the destination’s batch system.

## The alert that matters

Most metrics keep their last value when the controller stops, and a frozen dashboard looks healthy. Alert on the time since the last good pass:

```text
time() - tckestrel_loop_last_success_timestamp_seconds > 900
```

This catches a controller that has stopped as well as one whose passes keep failing.

## Old data has to expire

The metrics file of a dead job stays on disk until the next pass. Without a time limit, its last rate would still be added to the link. The dashboards ignore a job whose last upload is more than 120 seconds old. That allows for a missed upload or two and a late scrape.

## Dashboards

| Dashboard | Shows |
| --- | --- |
| [Links](https://github.com/dynamic-entropy/xrdhover/blob/b113810/dashboards/xrdhover-dc27.json) | Achieved and target rate, errors and latency for each link |
| [Jobs](https://github.com/dynamic-entropy/xrdhover/blob/b113810/dashboards/xrdhover-dc27-per-job.json) | One line per job, to find the odd one out |
| [Controller](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/dashboards/tckestrel-dc27.json) | Queue state, decisions and resource use |

Import the JSON into Grafana and set the `job` variable to the name of your Prometheus scrape job. The [monitoring notes](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/docs/monitoring.md) cover permissions and file layout.
