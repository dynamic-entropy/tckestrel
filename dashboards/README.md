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

Import: Grafana → **Dashboards → New → Import** → upload the JSON → pick
that Prometheus datasource.
