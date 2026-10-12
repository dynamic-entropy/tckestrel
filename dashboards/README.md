# Grafana dashboards

Importable JSON for ops Grafana (xrdmon). The observability stack is not
shipped here.

| File | Story |
| --- | --- |
| [`tckestrel-dc27.json`](tckestrel-dc27.json) | Condor ClassAds (`tckestrel_*`; Alloy `job` is `integrations/unix`): job status, dest mismatch, worker nodes and jobs per node, slot CPU/memory/disk vs one request line, holds. Control-loop tick (`tckestrel_loop_*`) from `tckestrel_loop.prom`. |

Producer: `tckestrel metrics -c examples/controller.yaml` writes `tckestrel.prom`
every `--interval` until the campaign queue is empty (`--background` forks). On
this laptop pass `--out ~/alloy/textfile_collector/tckestrel.prom` (YAML
`chirp_prom_path` is the cmscon dir). See [alloy/README.md](../alloy/README.md).
On cmscon the default is `submit.chirp_prom_path`.
Do not run metrics on both hosts for the same campaign. Alloy scrapes the
directory; no relabel. Series keep `job="integrations/unix"`.

Import: Grafana → **Dashboards → New → Import** → upload the JSON → pick the
Prometheus datasource that receives Alloy `remote_write`.
