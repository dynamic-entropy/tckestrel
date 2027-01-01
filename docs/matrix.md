---
hide: [toc]
---
# Workload matrix

A campaign is a CSV file. Each row is a site that stores data, each column is a site that runs jobs, and each cell is a rate in Gbps. Change the rate of one job to see how the whole fleet changes shape.

<div class="live" id="matrix" data-live="matrix">Loading the matrix…</div>

## From a rate to jobs

`jobs = link rate ÷ rate of one job`

A 10 Gbps link made of 0.1 Gbps jobs needs 100 jobs. The division has to be exact. tckestrel rejects a plan that leaves a remainder, because rounding would silently run a different experiment from the one you wrote down.

**Small jobs limit the damage.** Losing one of 100 jobs costs 1% of the link. Losing one of five costs 20%.

**Large jobs limit the overhead.** Every job takes a slot, a file list, a queue entry and a metrics file. Halving the job rate doubles all of them.

Large campaigns can mix both. With `plan.rate_sets`, bigger links use bigger jobs and a few small jobs fill the remainder. The [configuration reference](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/docs/configuration.md#plan) has the rules.

## Why the jobs end at different times

Equal jobs that start together would finish together, and the link would drop to zero while replacements wait in the queue. tckestrel spreads the end times of one link over 30 minutes. Later jobs run longer and get more files, so each one stays busy until its end.

## Why each job has its own files

If two jobs read the same file, a cache could answer the second one and the traffic would never cross the network. tckestrel gives every queued job a separate list. When it refreshes the lists each hour, files held by a queued job stay reserved for that job.

??? info "In the code"

    - Rates to jobs: [`assigned_rates`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/plan.py#L235)
    - End times: [`job_duration_s`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/config.py#L49)
    - Files held by queued jobs: [`_held_lfns`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/run.py#L675)
