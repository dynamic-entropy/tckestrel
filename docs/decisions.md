# Design decisions

Each choice below solved one problem and accepted another. The costs are listed because they’re where the design will be tested first.

## Compare, don’t remember

**Choice.** Every pass reads the full queue and works out the difference from the plan.

**Alternative.** React to events such as “job finished”, and keep a running count.

**Why.** A missed event leaves a count wrong until someone notices. A full comparison corrects itself on the next pass.

**Cost.** Reactions take up to a minute longer than they could, and every pass queries every job.

## Plan the job count, report the throughput

**Choice.** Measured throughput never raises or lowers the number of jobs.

**Alternative.** Keep adding jobs until the measured rate matches the plan.

**Why.** Batch queues start jobs late, so that loop would overshoot. It would also hide the slow links a challenge is meant to find. [More on this](rate-control.md#why-the-controller-leaves-the-rate-alone)

**Cost.** A link that can only reach 80% stays at 80%. Someone has to read the dashboard and decide what to do.

## Put the rate limit in the job

**Choice.** Each job enforces its own rate, with no coordinator.

**Alternative.** Hand out tokens from a central service.

**Why.** A central limiter would sit on the path of every read, across continents. Local buckets keep working when the controller is down.

**Cost.** One job can’t use credit another job left unspent. If ten jobs fall short, the other ninety don’t compensate.

## Give slots numbers

**Choice.** A link has slots 0 to N−1, and each job belongs to one.

**Alternative.** Count the jobs and top them up.

**Why.** A numbered slot can carry its own files, run time and retry history. It also makes duplicates visible.

**Cost.** A slot stays occupied while HTCondor finishes removing its job, so some replacements wait for an extra pass.

## Use files as the interface

**Choice.** The plan is two files, and metrics are text files that node_exporter already knows how to read.

**Alternative.** An API server, a database and a metrics gateway.

**Why.** Operators can use an editor and `diff`. There’s no extra service to run on the submit host. Jobs need no inbound or direct connection to the monitoring system.

**Cost.** Files can be read while half written, so tckestrel waits until it sees the same bytes twice. An edit takes effect one pass later.

## Keep scheduling in HTCondor

**Choice.** tckestrel submits and removes jobs. HTCondor chooses the machine.

**Why.** Site access, fair share, credentials and file transfer are solved there already.

**Cost.** tckestrel can’t promise when a job starts. A planned link may stay partly idle for as long as the site is busy.

## Where the design stops

- **One controller per campaign.** A lock on the submit host prevents a second one. There’s no automatic failover. While the controller is down, running jobs continue and finished ones aren’t replaced.
- **One submit host.** Jobs, metrics and the plan all pass through it. If it’s lost, the campaign is lost.
- **Constant rates.** A plan can be edited at any time, but it has no schedule or ramp.
- **Access to CMS services.** File lists come straight from the Rucio database, and site names follow the CMS pool. Another experiment would need to adapt both.
- **Reads only.** The jobs discard what they read. Writes and third-party copies are out of scope.
