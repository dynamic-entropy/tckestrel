#!/bin/bash
# Container entry point: start the storage server and the pool, then run the
# tests as a login user. HTCondor does not run jobs submitted by root.
set -euo pipefail

store=/srv/xrootd/store/mc/PREMIX
mkdir -p "$store"
# Sparse files: full size to a reader, no space on disk.
for n in $(seq 0 19); do truncate -s 1G "$store/f$n.root"; done
mkdir -p /var/log/xrootd /var/spool/xrootd /run/xrootd
chown -R xrootd:xrootd /srv/xrootd /var/log/xrootd /var/spool/xrootd /run/xrootd
cat > /etc/xrootd/integration.cfg <<'CFG'
xrd.port 1094
oss.localroot /srv/xrootd
all.export /store r/o
all.adminpath /var/spool/xrootd
all.pidpath /run/xrootd
# Logs every open, for the file-order test.
xrootd.trace fs
CFG
xrootd -b -R xrootd -l /var/log/xrootd/xrootd.log -c /etc/xrootd/integration.cfg

condor_master
deadline=$((SECONDS + 120))
until [ "$(condor_status -af Name 2>/dev/null | wc -l)" -eq 6 ] \
  && condor_q >/dev/null 2>&1 \
  && xrdfs localhost:1094 stat /store/mc/PREMIX/f0.root >/dev/null 2>&1; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "the pool or the storage server did not start" >&2
    condor_status >&2 || true
    tail -n 30 /var/log/condor/MasterLog /var/log/condor/StartLog /var/log/xrootd/xrootd.log >&2 || true
    exit 1
  fi
  sleep 1
done
condor_version
condor_status -af Name GLIDEIN_CMSSite Arch
xrdhover version

exec runuser -u tck -- env HOME=/home/tck \
  /opt/venv/bin/python -m pytest -p no:cacheprovider -v integration "$@"
