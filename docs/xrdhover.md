# Running XrdHover

XrdHover is an XRootD load generator. It takes a list of files and a target rate, reads the files over `root://` under a token-bucket limit, and reports throughput, latency and errors. It runs on Linux with the XRootD 6 client library, standalone or as the payload of a TCKestrel job.

## Installation

These pages describe version 0.7.2. On an EL9 machine with `xrootd-client` 6 installed:

```sh
curl -fsSL https://github.com/dynamic-entropy/xrdhover/releases/latest/download/install.sh | sudo VERSION=0.7.2 bash
xrdhover version
```

Without `VERSION`, the script installs the latest release. It verifies the published checksum, but only warns if the checksum file or a checksum tool is unavailable. For EL10, add `ARCH=linux-amd64-el10` before `bash`. Current releases cover x86-64 only. On ARM, build from source.

??? note "Build from source"

    You need CMake 3.24 or later, a C++17 compiler, OpenSSL and the XRootD 6 development files.

    ```sh
    git clone https://github.com/dynamic-entropy/xrdhover.git
    cd xrdhover
    cmake -S . -B build
    cmake --build build -j
    ctest --test-dir build --output-on-failure
    ```

## Loopback test

From a source checkout, with the `xrootd` server installed. The script generates a 256 MiB test file and serves it on loopback.

```sh
dev/local-server.sh --background
build/xrdhover run workloads/example.json --skip-auth-check
dev/local-server.sh --stop
```

The run lasts 30 seconds and ends with a summary, where `achieved` should be close to the 400 Mbps target.

## Workload file

A grid job is configured entirely by one JSON workload file, which also serves as the record of its parameters.

```json
{
  "schema_version": 1,
  "run_id": "T2_CH_CERN__T1_US_FNAL",
  "duration": "8000s",
  "seed": 1,
  "auth": { "mode": "x509" },
  "targets": [
    {
      "name": "T2_CH_CERN__T1_US_FNAL",
      "endpoint": "root://storage.example.org:1094/",
      "filelist": "files.txt",
      "target_rate": "100Mbps",
      "read_pattern": {
        "read_size": "16MiB",
        "max_session_bytes": "512MB",
        "max_inflight": 16
      }
    }
  ],
  "client_tuning": { "session_timeout": "10m" },
  "metrics": { "interval": "30s" }
}
```

| Field | Meaning |
| --- | --- |
| `target_rate` | Target throughput in bits per second. `"0"` disables the limiter. |
| `filelist` | One path per line, opened in order and repeated from the start when exhausted. |
| `read_size` | Size of one read request, and the token bucket charge. |
| `max_session_bytes` | Bytes read per file open, from a random offset. |
| `max_inflight` | Maximum concurrent sessions, each with one open file. |
| `session_timeout` | Maximum duration of a session, from open to close, including waits for tokens. The default is 60 s. |

Set `session_timeout` well above `max_session_bytes` ÷ `target_rate`. In this example a session takes about 41 seconds at the target rate, so the default would leave little margin on a slow path. TCKestrel sets this value itself.

With `"mode": "x509"`, `probe` and `run` require a proxy, taken from `X509_USER_PROXY` or the default proxy location. For `run` it must remain valid for the workload duration plus 300 seconds.

Unknown fields are rejected. `validate` parses the file without network access, and `probe` opens the first files of the list:

```sh
xrdhover validate job.json
xrdhover probe job.json --limit 5
xrdhover run job.json
```

## Exit codes

TCKestrel uses the exit code to distinguish setup failures from an unreadable source.

| Code | Meaning |
| --- | --- |
| 0 | At least one session succeeded, or none failed |
| 1 | Every session failed |
| 2 | Bad configuration, credentials or file list |
| 3 | Nothing could be read for 10 minutes |

The [workload reference](https://github.com/dynamic-entropy/xrdhover/blob/v0.7.2/docs/workload.md) lists every field and metric. [Running a campaign](campaign.md) covers the same workload at fleet scale.
