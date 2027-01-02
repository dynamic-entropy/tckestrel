# Running a campaign

A campaign is one directory containing `controller.yaml` and `matrix.csv`, reconciled by one `tckestrel run` process. Production campaigns require a CMS submit host and Rucio database access; the controller can also run locally against a simulated schedd.

## Local run with a simulated schedd

The test suite provides substitutes for the HTCondor commands and the replica catalog. The control loop is the production code, but no job executes and no data is transferred. Linux, Git, OpenSSL and [uv](https://docs.astral.sh/uv/) are required.

```sh
git clone https://github.com/dynamic-entropy/tckestrel.git
cd tckestrel
uv sync --group dev
mkdir -p /tmp/campaign/prom
```

Create a two-link campaign:

```sh
cat > /tmp/campaign/matrix.csv <<'EOF'
source,T1_US_FNAL,T1_DE_KIT
T2_CH_CERN,0.6,0.3
EOF

cat > /tmp/campaign/controller.yaml <<'EOF'
campaign_id: demo
matrix: matrix.csv
plan:
  duration_s: 8000
  target_rate_gbps: 0.1
submit:
  prom_path: /tmp/campaign/prom/
  condor_pool: pool.example.org
  condor_schedd: schedd.example.org
EOF
```

Start the controller. The simulated setup shortens the pass interval to five seconds.

```sh
TCKESTREL_HOME=/tmp/campaign uv run python tests/fake_schedd.py run
```

After two passes, `status` in a second terminal reports three and six running jobs:

```sh
export TCKESTREL_HOME=/tmp/campaign
uv run python tests/fake_schedd.py status
```

**Queue query failure.** Make the next two `condor_q` calls fail:

```sh
uv run python tests/fake_schedd.py fault condor_q fail 2
```

The controller logs `pass failed (1 in a row)` and `(2 in a row)`, submits nothing, and resumes on the third pass. `status` also queries the queue, so running it immediately would consume one of the two failures.

**Unreadable source.** End every CERN to Fermilab job with exit code 3:

```sh
uv run python tests/fake_schedd.py finish T2_CH_CERN T1_US_FNAL 3
```

The next pass logs `reason=no-reads` for that link. Its running count stays at 0 for 15 minutes, until the index suspensions expire, while the link to KIT is unaffected.

To test a live edit, change a rate in `matrix.csv`. `uv run python tests/fake_schedd.py diff` lists the resulting job changes, and the controller adopts the edit on the second pass that reads the same bytes.

## Production prerequisites

- Submit access to the CMS HTCondor pool
- HTCondor client authentication for that pool
- Read access to the Rucio database. `TCKESTREL_RUCIO_DB_USER`, `TCKESTREL_RUCIO_DB_PASSWORD` and `TCKESTREL_RUCIO_DB_DSN` are read from the environment or from `$TCKESTREL_HOME/tckestrel.env`. Restrict that file to its owner.
- A grid proxy named by `X509_USER_PROXY`. It must remain valid for at least `duration_s` + 2,100 seconds, or TCKestrel will not submit.
- A node_exporter textfile directory for [metrics](monitoring.md)

TCKestrel downloads the XrdHover version named in `payload.xrdhover_version`, and transfers it with each job. Nothing is installed on the workers.

Copy the [example controller file](https://github.com/dynamic-entropy/tckestrel/blob/v0.7.1/examples/controller.yaml) and [matrix](https://github.com/dynamic-entropy/tckestrel/blob/v0.7.1/examples/matrix.csv) into the campaign directory. Replace the placeholders for the metrics path, pool and schedd, and set the accounting group if the pool uses one.

`--dry-run` prints the plan, and `--test` checks database and queue access. Neither submits jobs.

```sh
export TCKESTREL_HOME=/path/to/campaign
uv run tckestrel run --dry-run
uv run tckestrel run --test
uv run tckestrel run
```

## Live configuration changes

`controller.yaml` and `matrix.csv` are edited in place while the controller runs. A valid edit is adopted without confirmation; run `tckestrel diff` immediately after saving to see its effect.

| Command | Function |
| --- | --- |
| `tckestrel diff` | Job changes implied by the edited files |
| `tckestrel status` | Plan in force, last pass result, jobs per link and stopped links |
| `tckestrel jobs` | Campaign jobs in the queue |
| `tckestrel rollback` | Restore the previous version of both files |

`state` in `controller.yaml` applies to the whole campaign:

| State | Effect |
| --- | --- |
| `running` | Reconcile every link |
| `paused` | Suspend submits and removals. Queued and running jobs are unaffected. |
| `stopped` | Remove all jobs of the campaign |

Terminating the controller leaves its jobs in the queue. To end a campaign and remove its jobs, set `state: stopped` while the controller is running.

## Primary settings

| Setting | Meaning |
| --- | --- |
| `plan.target_rate_gbps` | Throughput of one job, which determines the [job count](matrix.md#job-count) |
| `plan.duration_s` | Minimum job run time. Higher values reduce queue churn and lengthen the file lists. |
| `plan.max_session_bytes` | Bytes read per file open |
| `submit.snapshot_interval_s` | Metrics interval of each job |
| `scitag` | Flow identifier sent to the storage server for network flow marking |

The [configuration reference](https://github.com/dynamic-entropy/tckestrel/blob/v0.7.1/docs/configuration.md) documents every setting, and the [operations page](https://github.com/dynamic-entropy/tckestrel/blob/v0.7.1/docs/operations.md) covers installation, upgrades and the systemd service.
