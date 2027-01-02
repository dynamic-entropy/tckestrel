# Operations

Run TCKestrel on the schedd host: the schedd has to read the job directories, and `tckestrel run` reads the metric files that the jobs write there. The examples use `/data/tckestrel` for the checkout and `/data/campaign` for the campaign directory. Replace both.

## Installation

```sh
git clone https://github.com/dynamic-entropy/tckestrel.git /data/tckestrel
cd /data/tckestrel
uv sync --no-dev --python 3.12
readlink -f .venv/bin/python
```

`readlink` shows the interpreter that the service will use. It must be on a local disk, not on AFS. If the home directory is on AFS, move uv's interpreters first, delete `.venv`, and run `uv sync` again:

```sh
export UV_PYTHON_INSTALL_DIR=/data/uv/python
```

`uv sync` keeps an existing `.venv`, so the variable alone does not move one.

`--no-dev` leaves out pytest and the `htcondor` Python bindings. TCKestrel then uses `condor_submit`, `condor_q` and `condor_rm`, which requires `submit.condor_pool` or `submit.condor_schedd` in `controller.yaml`. With neither key it queries the local schedd through the bindings, and they have to be installed.

## Campaign directory

```sh
mkdir -p /data/campaign
cp examples/controller.yaml examples/matrix.csv /data/campaign/
```

Replace at least these values in `controller.yaml`:

- `campaign_id`
- `submit.prom_path`, the node_exporter textfile directory ([monitoring.md](monitoring.md))
- `submit.condor_pool` and `submit.condor_schedd`
- `auth.accounting_group` and `auth.accounting_group_user`, if the pool uses accounting groups

[configuration.md](configuration.md) documents every key. TCKestrel writes file lists, job directories, saved versions and the XrdHover binary below the campaign directory.

## Credentials

Three credentials are independent of each other.

**Rucio database.** Copy [the template](../deploy/tckestrel.env.example), fill in the three `TCKESTREL_RUCIO_DB_*` values, and restrict the file. Do not commit it.

```sh
cp deploy/tckestrel.env.example /data/campaign/tckestrel.env
chmod 600 /data/campaign/tckestrel.env
```

`TCKESTREL_ENV` can name another file. A variable already in the environment takes precedence over the file.

**Storage proxy.** The jobs read from storage with the proxy in `X509_USER_PROXY`. When that is unset, TCKestrel uses the path from `voms-proxy-info --path`.

```sh
export X509_USER_PROXY=$(voms-proxy-info --path)
voms-proxy-info --file "$X509_USER_PROXY" --timeleft
```

Before submitting, TCKestrel reads the end of the certificate with `openssl`, and the end of its VOMS attributes when `voms-proxy-info` is installed. The earlier of the two must be at least `plan.duration_s` + 2,100 seconds away, or `auth.proxy.min_ttl_s` when that is set; the example sets 25,200. Otherwise the pass fails and submits nothing. Renew the file in place, and the next pass reads it.

**HTCondor.** On a schedd host whose configuration authenticates local submits, leave `_condor_SEC_CLIENT_AUTHENTICATION_METHODS` and `_condor_SEC_TOKEN_DIRECTORY` unset. Setting them forces IDTOKENS. On another machine, `_condor_SEC_TOKEN_DIRECTORY` names the directory with the token files.

## Starting

```sh
export TCKESTREL_HOME=/data/campaign
cd /data/tckestrel
.venv/bin/tckestrel run --dry-run
.venv/bin/tckestrel run --test
.venv/bin/tckestrel run
```

One process runs per campaign directory. It locks `run/tckestrel.lock`, and a second `tckestrel run` exits 2.

From another shell with the same `TCKESTREL_HOME`:

```sh
.venv/bin/tckestrel status
.venv/bin/tckestrel jobs
```

A healthy job is `Running`, its `MachineAttrGLIDEIN_CMSSite0` is the destination in the matrix, and its byte count rises between two queries. `Held` (`JobStatus` 5) is HTCondor's held state: the job is not running and needs attention.

## Stopping

Ctrl-C or SIGTERM stops the controller when its current pass has finished. Its jobs stay in the queue, and a restart resumes the version in force.

To end the campaign and remove its jobs, set `state: stopped` in `controller.yaml` while the controller runs. [Changing a running campaign](configuration.md#changing-a-running-campaign) covers other edits.

## Upgrading

Stop the controller, then:

```sh
cd /data/tckestrel
git pull
uv sync --no-dev --python 3.12
```

Start it again with the same command.

## systemd

[deploy/tckestrel.service](../deploy/tckestrel.service) is a unit template. At CERN, Puppet fills in the placeholders and installs it. It runs the binary in `.venv` directly, without uv, and appends the log to one file. `systemctl stop` leaves the jobs in the queue, as Ctrl-C does.

| Placeholder | Value |
|---|---|
| `__TCKESTREL_USER__` | Account that owns the jobs |
| `__TCKESTREL_WORKDIR__` | The checkout |
| `__TCKESTREL_BIN__` | `.venv/bin/tckestrel` in the checkout, as an absolute path |
| `__TCKESTREL_HOME__` | The campaign directory |
| `__TCKESTREL_ENV__` | The file with the database credentials |
| `__TCKESTREL_PROXY__` | The storage proxy |
| `__TCKESTREL_LOG__` | The log file |

## Logging

Progress and errors go to stderr, and command output goes to stdout. The level is `INFO`. Change it with `TCKESTREL_LOG_LEVEL` or `--log-level`, which takes precedence: `DEBUG`, `INFO`, `WARNING` or `ERROR`.

```text
2026-12-03 15:05:01 INFO tckestrel.prepare: connecting to the Rucio database
```
