# Grafana dashboards

Importable JSON for ops Grafana (xrdmon). The observability stack is not
shipped here.

| File | Story |
| --- | --- |
| [`tckestrel-dc27.json`](tckestrel-dc27.json) | Condor ClassAds (`tckestrel_*`; Alloy `job` is `integrations/unix`): job status, dest mismatch, slot CPU/memory/disk vs one request line, holds. |

Producer: `tckestrel metrics -c controller.yaml` writes `tckestrel.prom` into the
Alloy textfile directory (`submit.chirp_prom_path`). Alloy already scrapes that
dir; no relabel and no Alloy restart. Series keep `job="integrations/unix"` —
select it in the dashboard job dropdown. `tckestrel_*` names keep this view
off the payload panels. Timer: xrdprom README section 7.7.

Import: Grafana → **Dashboards → New → Import** → upload the JSON → pick the
Prometheus datasource that receives Alloy `remote_write`.
