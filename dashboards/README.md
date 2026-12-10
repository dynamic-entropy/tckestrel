# Grafana dashboards

Importable JSON. The Prometheus that scrapes the schedd `:9100` is the
datasource. CMS monitoring labels that scrape `job=si`. How the files get
onto that port: [../docs/monitoring.md](../docs/monitoring.md).

| File | Story |
| --- | --- |
| [`tckestrel-dc27.json`](tckestrel-dc27.json) | Condor inventory (`tckestrel_*`): job status, worker nodes and jobs per node, slot CPU/memory/disk as the mean against the request. Controller rate and submit/remove actuation (`tckestrel_loop_*`) from `tckestrel_loop_<campaign_id>.prom`. |

`tckestrel run` on the schedd writes `<textfile directory>/tckestrel.prom`
and `tckestrel_loop_<campaign_id>.prom` on each tick. One `tckestrel run` owns
`tckestrel.prom` in that directory.

The JSON defaults the `job` variable to `si`.

Time-series panels use a **Bin** dropdown: Auto (default, floor 1m), 1m, 5m, or 15m. Each point is the average of that line over Grafana's step, held flat across the bin. A 1-minute bin is the average of two 30-second scrapes. The Worker nodes, Jobs / node, and Max jobs / node stats, and the Dest × status and Jobs per worker tables, stay on the latest sample.

Import: Grafana → **Dashboards → New → Import** → upload the JSON → pick
that Prometheus datasource.
