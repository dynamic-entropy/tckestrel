# Run a campaign

You can try the whole controller on a laptop first. Real campaigns need a CMS submit host and database access.

## Try it without a grid

The test suite includes a stand-in scheduler and file catalog. The controller is the real one. No job runs and no data moves. You need Git, OpenSSL and [uv](https://docs.astral.sh/uv/).

```sh
git clone https://github.com/dynamic-entropy/tckestrel.git
cd tckestrel
uv sync --group dev
mkdir -p /tmp/campaign/prom
```

Write a small plan:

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

Start the controller. In this mode it makes a pass every five seconds.

```sh
TCKESTREL_HOME=/tmp/campaign uv run python tests/fake_schedd.py run
```

Then cause some trouble from a second terminal:

```sh
export TCKESTREL_HOME=/tmp/campaign
uv run python tests/fake_schedd.py status
# The next two queue queries fail.
uv run python tests/fake_schedd.py fault condor_q fail 2
# Every CERN to Fermilab job ends because it could read nothing.
uv run python tests/fake_schedd.py finish T2_CH_CERN T1_US_FNAL 3
uv run python tests/fake_schedd.py status
```

Change a rate in `matrix.csv` while it runs. `uv run python tests/fake_schedd.py diff` shows what the edit will do, and the controller adopts it on the second pass that sees it.

## What a real campaign needs

- A host that can submit to the CMS HTCondor pool
- Read access to the Rucio database
- A grid proxy that outlives the longest job. `X509_USER_PROXY` names the file.
- A directory that node_exporter reads, for [metrics](monitoring.md)

tckestrel downloads the xrdhover version named in `payload.xrdhover_version`, so you don’t need to install it on the workers.

Copy the [example controller file](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/examples/controller.yaml) and [matrix](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/examples/matrix.csv) into your campaign directory and edit both. The example is filled in for one specific CMS host. Replace the metrics path, pool, scheduler name and accounting settings with your own.

Check before you start. The dry run prints the plan, and the test checks the database and the queue.

```sh
export TCKESTREL_HOME=/path/to/campaign
uv run tckestrel run --dry-run
uv run tckestrel run --test
uv run tckestrel run
```

## Change a running campaign

Edit `controller.yaml` or `matrix.csv` in place. There’s no restart and no confirmation step, so look at the effect first.

| Command | What it does |
| --- | --- |
| `tckestrel diff` | Shows what your edit would change |
| `tckestrel status` | Shows the plan in force and the jobs on each link |
| `tckestrel jobs` | Lists the jobs in the queue |
| `tckestrel rollback` | Restores the previous version of both files |

`state` in `controller.yaml` controls the whole campaign:

| State | Effect |
| --- | --- |
| `running` | Keep every link at its plan |
| `paused` | Leave the queue alone. Running jobs carry on. |
| `stopped` | Remove every job of this campaign |

**Stopping the controller doesn’t stop the jobs.** Ctrl-C leaves them in the queue, which is what makes restarts safe. Set `state: stopped` to end a campaign.

## Settings to decide first

| Setting | What it decides |
| --- | --- |
| `plan.target_rate_gbps` | Rate of one job, and so the [number of jobs](matrix.md) |
| `plan.duration_s` | Shortest job run. Longer jobs mean less churn and longer file lists. |
| `plan.max_session_bytes` | How much is read per file open |
| `submit.snapshot_interval_s` | How often each job reports |
| `scitag` | Flow label that lets networks recognise the traffic |

Every setting is in the [configuration reference](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/docs/configuration.md).
