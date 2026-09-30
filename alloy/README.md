# Alloy on the submit laptop

cmscon Alloy scrapes chirp `.prom` files from grid jobs. This Alloy scrapes
`tckestrel.prom` written by `tckestrel metrics` on **this machine** (remote
`condor_q`, local file).

Do **not** run `tckestrel metrics` on cmscon and here for the same campaign —
Grafana would double-count `tckestrel_*`.

## Layout

```text
$HOME/alloy/alloy                  # binary (linux-arm64 on this Fedora)
$HOME/alloy/config.alloy           # copy of alloy/config.alloy from this repo
$HOME/alloy/textfile_collector/    # tckestrel.prom
$HOME/alloy/data/                  # WAL
```

## Install (aarch64)

```sh
VER=1.19.2
cd /tmp
curl -fsSLO "https://github.com/grafana/alloy/releases/download/v${VER}/alloy-linux-arm64.zip"
curl -fsSLO "https://github.com/grafana/alloy/releases/download/v${VER}/SHA256SUMS"
grep alloy-linux-arm64.zip SHA256SUMS | sha256sum -c -
unzip -o alloy-linux-arm64.zip
mkdir -p "$HOME/alloy/textfile_collector" "$HOME/alloy/data"
install -m 0755 alloy-linux-arm64 "$HOME/alloy/alloy"
cp /home/rchauhan/dev/tckestrel/alloy/config.alloy "$HOME/alloy/config.alloy"
"$HOME/alloy/alloy" fmt "$HOME/alloy/config.alloy"
"$HOME/alloy/alloy" --version
```

## Run

Start it detached. The pid file is `$HOME/alloy/alloy.pid` and the log is `$HOME/alloy/alloy.log`.

```sh
setsid "$HOME/alloy/alloy" run "$HOME/alloy/config.alloy" \
  --storage.path="$HOME/alloy/data" \
  --server.http.listen-addr=127.0.0.1:12345 \
  >>"$HOME/alloy/alloy.log" 2>&1 </dev/null &
echo $! >"$HOME/alloy/alloy.pid"
```

Stop it with `kill "$(cat "$HOME/alloy/alloy.pid")"`. Then, from this machine (live YAML is gitignored `examples/controller.yaml`):

```sh
uv run tckestrel metrics --config examples/controller.yaml --background \
  --out "$HOME/alloy/textfile_collector/tckestrel.prom"
# prints pid N, log …/tckestrel.prom.log, pidfile …/tckestrel.prom.pid
uv run tckestrel metrics --config examples/controller.yaml --status \
  --out "$HOME/alloy/textfile_collector/tckestrel.prom"
uv run tckestrel metrics --config examples/controller.yaml --stop \
  --out "$HOME/alloy/textfile_collector/tckestrel.prom"
```

`--out` is required on this laptop while YAML `submit.chirp_prom_path` is the
cmscon collector path. Empty `chirp_prom_path` would default to
`$HOME/alloy/textfile_collector/tckestrel.prom`. `condor_q` still uses YAML
`submit.condor_pool`.
