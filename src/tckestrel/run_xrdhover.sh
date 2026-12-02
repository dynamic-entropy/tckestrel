#!/bin/bash
# CMS Connect-style wrapper: take LD_LIBRARY_PATH from a host-OS-matching
# CMSSW (libXrdCl.so.6 + that collection's libstdc++), then exec xrdhover.
# Do not eval the rest of scram runtime (PATH / Python / X509 / ROOTSYS).
# Do not trust cmsset's SCRAM_ARCH (it is usually el8) and do not cmsrel
# on the WN.
set -euo pipefail

CMSSW="${CMSSW:-CMSSW_20_1_0_pre2}"
while [ $# -gt 0 ]; do
  case "$1" in
    -C|--cmssw)
      CMSSW="$2"
      shift 2
      ;;
    --)
      shift
      break
      ;;
    *)
      break
      ;;
  esac
done

SANDBOX=$(pwd)
XRDHOVER="${SANDBOX}/xrdhover"

# Locate condor_chirp before cmsset_default.sh rewrites PATH. On CMS Connect
# glideins the config file is often /srv/... while the binary lives in the
# glidein Condor tree or on the original PATH.
find_condor_chirp() {
  local d c
  if [ -n "${_CONDOR_CHIRP_CONFIG:-}" ]; then
    d=$(dirname "$_CONDOR_CHIRP_CONFIG")
    for c in "$d/condor_chirp" "$d/../bin/condor_chirp" "$d/../libexec/condor_chirp"; do
      if [ -x "$c" ]; then
        printf '%s' "$c"
        return 0
      fi
    done
  fi
  for d in \
    ${CONDOR_LOCATION:+"$CONDOR_LOCATION/bin"} \
    ${CONDOR_LOCATION:+"$CONDOR_LOCATION/sbin"} \
    ${CONDOR_LOCATION:+"$CONDOR_LOCATION/libexec"} \
    ${GLIDEIN_CONDOR_DIR:+"$GLIDEIN_CONDOR_DIR/bin"} \
    /usr/libexec/condor \
    /usr/bin \
    /usr/sbin
  do
    if [ -x "$d/condor_chirp" ]; then
      printf '%s' "$d/condor_chirp"
      return 0
    fi
  done
  command -v condor_chirp 2>/dev/null || return 1
}

CHIRP=$(find_condor_chirp || true)

if [ ! -x "$XRDHOVER" ]; then
  echo "tckestrel: xrdhover is not in the sandbox" >&2
  exit 2
fi
if [ ! -f /cvmfs/cms.cern.ch/cmsset_default.sh ]; then
  echo "tckestrel: /cvmfs/cms.cern.ch/cmsset_default.sh is missing" >&2
  exit 2
fi

cpu=amd64
[ "$(uname -m)" = aarch64 ] && cpu=aarch64
host_os=el8
if [ -r /etc/os-release ]; then
  # shellcheck disable=SC1091
  . /etc/os-release
  case "${VERSION_ID%%.*}" in
    8) host_os=el8 ;;
    9) host_os=el9 ;;
    10) host_os=el10 ;;
  esac
fi

# shellcheck disable=SC1091
source /cvmfs/cms.cern.ch/cmsset_default.sh

# cmsset_default.sh almost always exports an el8 SCRAM_ARCH. Using that on a
# rhel9 glidein cmsenv's el8 CMSSW and then misses libssl.so.1.1.
case "${SCRAM_ARCH:-}" in
  "${host_os}_"*) ;;
  *) unset SCRAM_ARCH ;;
esac

pick_release() {
  local arch="$1"
  local cand
  for cand in \
    "/cvmfs/cms.cern.ch/${arch}/cms/cmssw/${CMSSW}" \
    "/cvmfs/cms.cern.ch/${arch}/cms/cmssw-patch/${CMSSW}"; do
    if [ -d "$cand" ]; then
      printf '%s' "$cand"
      return 0
    fi
  done
  return 1
}

rel=""
if [ -n "${SCRAM_ARCH:-}" ]; then
  rel=$(pick_release "$SCRAM_ARCH" || true)
fi
if [ -z "$rel" ]; then
  for gcc in gcc14 gcc13 gcc12 gcc11; do
    SCRAM_ARCH="${host_os}_${cpu}_${gcc}"
    rel=$(pick_release "$SCRAM_ARCH" || true)
    [ -n "$rel" ] && break
  done
fi
if [ -z "$rel" ]; then
  for cand in /cvmfs/cms.cern.ch/"${host_os}"_"${cpu}"_*/cms/cmssw/"${CMSSW}" \
    /cvmfs/cms.cern.ch/"${host_os}"_"${cpu}"_*/cms/cmssw-patch/"${CMSSW}"; do
    if [ -d "$cand" ]; then
      rel=$cand
      SCRAM_ARCH=$(echo "$cand" | awk -F/ '{print $4}')
      break
    fi
  done
fi

if [ -z "$rel" ]; then
  echo "tckestrel: ${CMSSW} not on CVMFS for host ${host_os}_${cpu}" >&2
  echo "tckestrel: do not cmsrel on the WN; pick a release that exists for this OS" >&2
  ls -d /cvmfs/cms.cern.ch/"${host_os}"_"${cpu}"_*/cms/cmssw/"${CMSSW}" \
    /cvmfs/cms.cern.ch/"${host_os}"_"${cpu}"_*/cms/cmssw-patch/"${CMSSW}" \
    2>/dev/null | head >&2 || true
  exit 2
fi

export SCRAM_ARCH
echo "tckestrel: LD_LIBRARY_PATH from ${rel} (SCRAM_ARCH=${SCRAM_ARCH} host=${host_os} cpu=${cpu})" >&2
cd "$rel"
# scram runtime also prints PATH/PYTHON*/X509/ROOTSYS/…. Only eval the library
# path: xrdhover needs libXrdCl.so.6 + gcc's libstdc++; condor_chirp (htchirp)
# needs the glidein's Python (CMSSW 3.12 dropped inspect.getargspec).
ld_line=$(scramv1 runtime -sh | grep '^export LD_LIBRARY_PATH=' || true)
cd "$SANDBOX"
if [ -z "$ld_line" ]; then
  echo "tckestrel: scram runtime did not export LD_LIBRARY_PATH" >&2
  exit 2
fi
eval "$ld_line"

# Glidein HOME/TMPDIR can be a dead path. X509_USER_PROXY is the JDL transfer
# (not overwritten: we never eval'd scram's X509). Cert dir is a fallback only.
if [ -z "${X509_CERT_DIR:-}" ] && [ -d /cvmfs/cms.cern.ch/grid/etc/grid-security/certificates ]; then
  export X509_CERT_DIR=/cvmfs/cms.cern.ch/grid/etc/grid-security/certificates
fi
if [ -z "${HOME:-}" ] || [ ! -w "${HOME:-/}" ]; then
  export HOME="$SANDBOX"
fi
if [ -z "${TMPDIR:-}" ] || [ ! -w "${TMPDIR}" ]; then
  export TMPDIR="$SANDBOX"
fi

if [ -z "${XRD_APPNAME:-}" ]; then
  export XRD_APPNAME=xrdhover
fi

echo "tckestrel: XRD_APPNAME=${XRD_APPNAME} XRD_LOGLEVEL=${XRD_LOGLEVEL:-} X509_USER_PROXY=${X509_USER_PROXY:-unset} X509_CERT_DIR=${X509_CERT_DIR:-unset}" >&2
if [ -n "${X509_USER_PROXY:-}" ]; then
  ls -l "$X509_USER_PROXY" >&2 || true
fi
if command -v voms-proxy-info >/dev/null 2>&1; then
  echo "tckestrel: voms-proxy-info --all" >&2
  voms-proxy-info --all >&2 || true
elif [ -n "${X509_USER_PROXY:-}" ] && [ -f "${X509_USER_PROXY}" ]; then
  echo "tckestrel: voms-proxy-info not on PATH; openssl x509" >&2
  openssl x509 -in "$X509_USER_PROXY" -noout -subject -issuer -dates >&2 || true
fi
# Host /lib64 is a fallback only. Prepending it hid gcc's libstdc++ and broke
# CMSSW libXrdCl.so.6 (GLIBCXX_3.4.3x / CXXABI_1.3.15). scram's path stays first.
if [ -n "${LD_LIBRARY_PATH:-}" ]; then
  export LD_LIBRARY_PATH="${LD_LIBRARY_PATH}:/lib64:/usr/lib64"
else
  export LD_LIBRARY_PATH="/lib64:/usr/lib64"
fi

if command -v ldd >/dev/null 2>&1; then
  echo "tckestrel: ldd xrdhover" >&2
  ldd "$XRDHOVER" >&2 || true
  if ldd "$XRDHOVER" 2>/dev/null | grep -q "not found"; then
    echo "tckestrel: xrdhover has unresolved libraries (exit 2)" >&2
    exit 2
  fi
fi

# Each proc reads its own slice. files.txt is what job.json names.
index="${TCKESTREL_INDEX:-0}"
case "$index" in
  ''|*[!0-9]*)
    echo "tckestrel: TCKESTREL_INDEX must be an integer" >&2
    exit 2
    ;;
esac
src="$SANDBOX/files_${index}.txt"
if [ ! -f "$src" ]; then
  echo "tckestrel: ${src} is not in the sandbox" >&2
  exit 2
fi
cp "$src" "$SANDBOX/files.txt"

# $(Process) arrives as TCKESTREL_INDEX. Stamp seed and metrics.job_id.
if [ -n "${TCKESTREL_INDEX:-}" ]; then
  case "$TCKESTREL_INDEX" in
    ''|*[!0-9]*)
      echo "tckestrel: TCKESTREL_INDEX must be an integer" >&2
      exit 2
      ;;
  esac
  if ! command -v python3 >/dev/null 2>&1; then
    echo "tckestrel: python3 is required to stamp job.json for this proc" >&2
    exit 2
  fi
  if [ ! -f "$SANDBOX/stamp_proc.py" ]; then
    echo "tckestrel: stamp_proc.py is not in the sandbox" >&2
    exit 2
  fi
  python3 "$SANDBOX/stamp_proc.py" "$SANDBOX/job.json"
fi

echo "tckestrel: _CONDOR_CHIRP_CONFIG=${_CONDOR_CHIRP_CONFIG:-unset} CONDOR_LOCATION=${CONDOR_LOCATION:-unset} GLIDEIN_CONDOR_DIR=${GLIDEIN_CONDOR_DIR:-unset}" >&2
if [ -n "$CHIRP" ]; then
  echo "tckestrel: condor_chirp ${CHIRP}" >&2
  export PATH="$(dirname "$CHIRP"):${PATH:-}"
else
  echo "tckestrel: condor_chirp not found (chirp metrics disabled)" >&2
fi

exec "$XRDHOVER" "$@"
