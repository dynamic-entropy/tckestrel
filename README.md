# TCKestrel

[![test](https://github.com/dynamic-entropy/tckestrel/actions/workflows/test.yml/badge.svg?branch=master)](https://github.com/dynamic-entropy/tckestrel/actions/workflows/test.yml)

TCKestrel generates XRootD traffic at specified rates between WLCG sites, for data challenges. It reads a matrix of target throughputs, one cell per source and destination, and maintains the HTCondor jobs that produce them. Each job runs [XrdHover](https://github.com/dynamic-entropy/xrdhover), which reads files from the source site and limits its own rate with a token bucket.

The [project website](https://dynamic-entropy.github.io/tckestrel/) explains the design, with an interactive matrix and a failure simulator.

```mermaid
flowchart LR
  plan["controller.yaml<br/>matrix.csv"] --> tck[TCKestrel]
  rucio[(Rucio database)] -->|files and replicas| tck
  tck <-->|submit, query, remove| condor[HTCondor]
  condor -->|start at destination| job[XrdHover job]
  storage[(Source storage)] ==>|root:// reads| job
  job -->|metrics every 30 s| prom[Metric files]
  prom --> tck
  prom --> grafana[Prometheus and Grafana]
```

Every 60 seconds TCKestrel compares the HTCondor queue with the plan and submits or removes jobs to match. A 10 Gbps link at 0.1 Gbps per job is 100 jobs. A link that runs below its target is reported, not given more jobs.

## Local demo

The test suite includes a simulated scheduler and file catalog, so the controller runs without grid access. No job executes and no data moves. Linux, Git, OpenSSL and [uv](https://docs.astral.sh/uv/) are required.

```sh
git clone https://github.com/dynamic-entropy/tckestrel.git
cd tckestrel
uv sync
mkdir -p /tmp/campaign/prom

cat > /tmp/campaign/matrix.csv <<'END'
source,T1_US_FNAL,T1_DE_KIT
T2_CH_CERN,0.6,0.3
END

cat > /tmp/campaign/controller.yaml <<'END'
campaign_id: demo
matrix: matrix.csv
plan:
  duration_s: 8000
  target_rate_gbps: 0.1
submit:
  prom_path: /tmp/campaign/prom/
  condor_pool: pool.example.org
  condor_schedd: schedd.example.org
END

TCKESTREL_HOME=/tmp/campaign uv run python tests/fake_schedd.py run
```

After two passes, about ten seconds, a second terminal shows six jobs on one link and three on the other:

```sh
TCKESTREL_HOME=/tmp/campaign uv run python tests/fake_schedd.py status
```

The same script can make HTCondor commands fail and end jobs with a chosen exit code. [Running a campaign](https://dynamic-entropy.github.io/tckestrel/campaign.html) has examples.

## Production use

TCKestrel is written for CMS. A real campaign needs:

- a host with the HTCondor command-line tools and permission to submit to the pool
- read access to the Rucio database
- an X.509 grid proxy that the source storage accepts
- a node_exporter textfile directory on the schedd, for metrics

Workers need CVMFS, which supplies the XRootD 6 client library. TCKestrel downloads the XrdHover binary and sends it with each job.

[docs/operations.md](docs/operations.md) covers installation, credentials, starting, stopping and upgrading.

## Campaign directory

`TCKESTREL_HOME` names a directory with two input files. In `matrix.csv`, rows are source sites, columns are destination sites and cells are Gbps. `controller.yaml` holds everything else. Start from [examples/](examples/) and replace its host names, paths and accounting user.

| Command | Function |
|---|---|
| `tckestrel run` | Maintain the campaign until interrupted |
| `tckestrel run --dry-run` | Print the planned links and job counts, without a database query or a submit |
| `tckestrel run --test` | Check the database connection and a queue query |
| `tckestrel status` | Show the plan in force, the last pass and the jobs of each link |
| `tckestrel jobs` | List the campaign's jobs |
| `tckestrel diff` | Show what the edited files would change |
| `tckestrel rollback [VERSION]` | Restore an earlier version of both files |

Both files can be edited while `tckestrel run` is active. A valid edit takes effect on the second pass that sees it, without confirmation, so run `tckestrel diff` first. Stopping the controller leaves its jobs in the queue; set `state: stopped` to remove them.

## Documentation

- [Operations](docs/operations.md): installation, credentials, service, upgrades
- [Configuration](docs/configuration.md): every `controller.yaml` key, and the control pass
- [HTCondor jobs](docs/condor.md): submit description and worker environment
- [Monitoring](docs/monitoring.md): metric files, Prometheus and Grafana
- [Dashboards](dashboards/README.md): importable Grafana JSON

## Tests

```sh
uv run pytest         # unit tests and the simulated scheduler
integration/run.sh    # HTCondor, XRootD and XrdHover in one container
```

The integration tests need Docker and an XrdHover checkout in `../xrdhover`, or wherever `XRDHOVER_DIR` points. They replace the Rucio database and CVMFS with stand-ins, so they cover neither the SQL nor the CMSSW libraries. Arguments go to pytest, and logs are left in `integration/output/`.

GitHub Actions runs both on pull requests, on pushes to `master`, and on `v*` and `ci-*` tags, against the `master` branch of XrdHover. A manual run can select another XrdHover branch or tag.

## License

[MIT](LICENSE)
