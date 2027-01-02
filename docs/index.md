---
title: Overview
hide: [toc]
---
# XRootD throughput control for WLCG data challenges

TCKestrel reads a matrix of target throughputs between storage and compute sites, and maintains a fleet of HTCondor jobs that generates that traffic. Each job runs XrdHover, an XRootD client that reads files from the source site and limits its own throughput with a token bucket.

Data challenges need a known load on specific links for hours at a time. Batch jobs don’t provide one unaided: they start late, land on faulty workers, finish, and read from storage whose latency varies. TCKestrel reconciles the job population every 60 seconds, and XrdHover paces individual reads.

## Target throughput matrix

Rows are source sites, columns are destination sites, and cells are target rates in Gbps. Select a cell to see its job count, file volume and run times. The values are those of the [example matrix](https://github.com/dynamic-entropy/tckestrel/blob/3d844a2/examples/matrix.csv); [Workload matrix](matrix.md) documents the conversion.

<div class="live" id="matrix" data-live="matrix">Loading the matrix…</div>

## Two-loop control

| | TCKestrel | XrdHover |
| --- | --- | --- |
| Controlled variable | Number of jobs per link | Throughput of one job |
| Setpoint | Link rate ÷ job rate | `target_rate` in the job’s workload file |
| Observes | HTCondor queue, per-job metric files | Token balance, read completions |
| Acts through | `condor_submit`, `condor_rm` | Admission of each read |
| Time scale | 60 s between passes | One read, 1.3 s at 100 Mbps |
| Runs on | Submit host | Worker node at the destination |

The loops are deliberately not cascaded. Measured throughput never raises the job count, so a link that underperforms is reported as underperforming instead of receiving more load. [Rate control](rate-control.md#no-throughput-feedback-into-job-count) gives the reasoning.

## Documentation

Design: [workload matrix](matrix.md), [architecture](architecture.md), [rate control](rate-control.md), [failures and recovery](failures.md), [design decisions](decisions.md).

Operation: [running XrdHover](xrdhover.md), [running a campaign](campaign.md), [HTCondor integration](htcondor.md), [monitoring](monitoring.md), [troubleshooting](troubleshooting.md).

## Names

**TCKestrel** is ThroughputController plus kestrel, the small falcon in the logo. **XrdHover** is Xrd, the usual abbreviation of XRootD, plus the kestrel’s hunting technique.

A kestrel searches for prey by hovering: it flies into the wind at the wind’s own speed and stays over one point on the ground, adjusting its wings and tail to each gust. In a wind-tunnel study of Nankeen kestrels, [the head moved by less than 5 mm](https://www.rmit.edu.au/news/all-news/2024/august/kestrel-flight) during this flight ([video](https://www.youtube.com/watch?v=JMkilRpEhjU), [paper](https://doi.org/10.1242/jeb.247305)). The American kestrel, whose colours this site uses, [hunts the same way](https://www.nps.gov/articles/species-spotlight-american-kestrel.htm).

XrdHover does the equivalent for a transfer rate. Its fixed point is the target throughput, the gusts are variations in storage and network latency, and the correction is the timing of each read.

The commands are lowercase: `tckestrel` and `xrdhover`.
