#!/usr/bin/env bash
# Run tckestrel and xrdhover against a real HTCondor pool, in one container.
#
#   integration/run.sh [pytest arguments]
#
# XRDHOVER_DIR is the xrdhover checkout to build (default: ../xrdhover).
# Job directories, controller logs, and daemon logs land in integration/output.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
xrdhover="$(cd "${XRDHOVER_DIR:-$root/../xrdhover}" && pwd)"
output="$root/integration/output"
image=tckestrel-integration
name="tckestrel-integration-$$"

docker build --build-context "xrdhover=$xrdhover" \
  -f "$root/integration/Containerfile" -t "$image" "$root"

code=0
docker run --init --name "$name" "$image" "$@" || code=$?

rm -rf "$output"
mkdir -p "$output"
for path in /home/tck/campaigns /var/log/condor /var/log/xrootd; do
  docker cp "$name:$path" - | tar -x -C "$output" || true
done
# The saved controller versions are read-only directories.
chmod -R u+rwX "$output"
docker rm -f "$name" >/dev/null
exit "$code"
