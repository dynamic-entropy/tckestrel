# Run XrdHover

XrdHover reads files over `root://` at a steady rate and reports what it achieved. You can use it alone to test one path. It needs Linux and the XRootD 6 client library.

## Install

These pages describe version 0.7.0. On an EL9 machine with `xrootd-client` 6 installed:

```sh
curl -fsSL https://github.com/dynamic-entropy/xrdhover/releases/latest/download/install.sh | sudo bash
xrdhover version
```

The installer checks the download against its published checksum. For EL10, end the first line with `| sudo ARCH=linux-amd64-el10 bash`. Current releases cover x86-64 only. On ARM, build from source.

??? note "Build from source"

    You need CMake 3.24 or later, a C++17 compiler, OpenSSL and the XRootD 6 development files.

    ```sh
    git clone https://github.com/dynamic-entropy/xrdhover.git
    cd xrdhover
    cmake -S . -B build
    cmake --build build -j
    ctest --test-dir build --output-on-failure
    ```

## Try it on one machine

This uses a source checkout and a local `xrootd` server. The script creates a 256 MiB test file.

```sh
dev/local-server.sh --background
build/xrdhover run workloads/example.json --skip-auth-check
dev/local-server.sh --stop
```

After 30 seconds you get a summary. `achieved` should be close to the 400 Mbps target.

## Describe a workload

Grid jobs take everything from one JSON file, so the file is a complete record of what the job was asked to do.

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
  "metrics": { "interval": "30s" }
}
```

| Field | Meaning |
| --- | --- |
| `target_rate` | Rate to hold, in bits per second. `"0"` removes the limit. |
| `filelist` | One path per line. Files are opened in order, then from the top again. |
| `read_size` | Size of one read. This is also what the token bucket charges. |
| `max_session_bytes` | How much to read from one open file, starting at a random offset. |
| `max_inflight` | How many files may be open at once. |

Unknown fields are errors. Check a file without any network traffic, then check that the files open:

```sh
xrdhover validate job.json
xrdhover probe job.json --limit 5
xrdhover run job.json
```

## Exit codes

TCKestrel relies on these to tell a bad setup from a bad source.

| Code | Meaning |
| --- | --- |
| 0 | At least one session succeeded, or none failed |
| 1 | Every session failed |
| 2 | Bad configuration, credentials or file list |
| 3 | Nothing could be read for 10 minutes |

[Run many of these as a campaign →](campaign.md)
