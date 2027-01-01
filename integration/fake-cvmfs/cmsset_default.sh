# Stand-in for the CMS environment. Like the real file, it exports an el8
# SCRAM_ARCH on every host, and puts scramv1 on PATH.
export SCRAM_ARCH=el8_amd64_gcc12
export PATH="/cvmfs/cms.cern.ch/common:$PATH"
