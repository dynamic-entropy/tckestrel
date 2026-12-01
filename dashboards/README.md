# Grafana dashboards

Importable JSON. The Prometheus that scrapes the schedd `:9100` is the
datasource. How the files get onto that port: [../docs/monitoring.md](../docs/monitoring.md).

| File | Story |
| --- | --- |
| [`tckestrel-dc27.json`](tckestrel-dc27.json) | Condor inventory (`tckestrel_*`): job status, dest mismatch, worker nodes and jobs per node, slot CPU/memory/disk vs one request line, holds. Control-loop tick (`tckestrel_loop_*`) from `tckestrel_loop_<campaign_id>.prom`. |

Producer: `tckestrel metrics -c examples/controller.yaml` on the schedd writes
`<textfile directory>/tckestrel.prom` every `--interval` until the
campaign queue is empty (`--background` forks). The loop writes
`tckestrel_loop_<campaign_id>.prom` beside it. Run only one metrics process
for that file.

The JSON still defaults the `job` variable to `integrations/unix`.
node_exporter does not add that label. Set `job` to the Prometheus job that
scrapes the schedd `:9100`.

Import: Grafana → **Dashboards → New → Import** → upload the JSON → pick
that Prometheus datasource.
