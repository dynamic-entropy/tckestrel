# Architecture

TCKestrel decides what should run. XrdHover does the reading. HTCondor and Rucio stay in charge of what they already do well.

[[diagram architecture]]

## Follow one cell

Take a cell that says Fermilab should read from CERN at 10 Gbps, using 0.1 Gbps jobs.

1. **Plan.** TCKestrel works out that the link needs 100 jobs, in slots numbered 0 to 99.
2. **Find files.** It asks the Rucio database for files with an available replica on CERN disk, and writes one list per slot.
3. **Pin the source.** Each file name becomes a full path on CERN’s own storage endpoint. Global redirectors are refused, because they could quietly serve the file from somewhere else.
4. **Pin the destination.** Jobs go to HTCondor with a requirement that only Fermilab slots can match.
5. **Read.** XrdHover starts on a worker at Fermilab and reads from CERN at 0.1 Gbps. The data is discarded on arrival.
6. **Report.** Every 30 seconds the job sends a small metrics file back to the submit host through HTCondor.
7. **Compare.** On its next pass TCKestrel counts the jobs again. Slot 42 finished? It submits slot 42.

With both ends pinned, a job that runs produces traffic on the link you asked for. That makes the result of a challenge possible to interpret.

## Who owns what

| State | Owner | If it’s lost |
| --- | --- | --- |
| Which jobs exist | HTCondor queue | The jobs are gone too. The next pass submits them again. |
| The plan in force | Read-only version on the submit host | TCKestrel adopts the operator’s files again. |
| Retry timers and stopped links | TCKestrel’s state file | Waits start over. Jobs aren’t duplicated. |
| Which files exist, and where | Rucio | Jobs keep the lists they have. New lists wait. |
| Rate and credit | Each XrdHover process | That job’s slot is refilled. |
| Metrics | One file per job | The job writes a new one within about 30 seconds. |

The queue is the only record of what’s running. TCKestrel’s own file holds policy, such as how long to wait, and never a list of jobs. Two records of the same fact would eventually disagree.

## Names do the coordination

Each job is called `source__destination__campaign__slot`. The same name appears in the queue, the metrics file and the dashboards, so the pieces can be joined without a shared database.

The slot number is what makes a pass safe to repeat. “Slot 42 is empty” stays true or false however many times you ask. “Submit one more job” doesn’t.

## Many clocks, no synchronisation

[[timescales]]

Nothing here needs two machines to agree on a moment. Each part acts on the latest state it can see and tolerates that state being a little old. A slow metrics file or a late pass delays a reaction. It doesn’t break one.

??? info "In the code"

    - One pass: [`_one_pass`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/run.py#L492)
    - The decision, with no I/O: [`plan_tick`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/controller.py#L319)
    - What survives a restart: [`LoopState`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/controller.py#L91)
    - Job names: [`scoped_job_id`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/scheduler.py#L44)
    - The worker’s main loop: [`RunEngine`](https://github.com/dynamic-entropy/xrdhover/blob/b113810/src/run_command.cc#L78)
