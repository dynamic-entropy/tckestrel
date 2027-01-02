---
title: Overview
hide: [navigation, toc]
---
<div class="hero" markdown>

# Hold planned traffic between sites you don’t control.

TCKestrel and XrdHover generate steady XRootD reads for CMS and WLCG data challenges. You write down how fast each site should read from every other site. They keep that plan running for hours, through crashes, slow storage and broken workers.

[Explore the architecture](architecture.md){ .md-button .md-button--primary }
[Break something](failures.md){ .md-button }
[Run it](xrdhover.md){ .md-button }

</div>

## The input is a table of rates

Pick a link to see the jobs it turns into.

<div class="live" id="matrix" data-live="matrix">Loading the matrix…</div>

This is the [example matrix](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/examples/matrix.csv) from the repository. [How a rate becomes jobs](matrix.md)

## Two loops keep the plan

<div class="pair" markdown>
<div markdown>

### TCKestrel holds the number of jobs

It runs beside the HTCondor queue. Every minute it compares the plan with the jobs that exist, then adds or removes the difference.

</div>
<div markdown>

### XrdHover holds the rate of one job

It runs at the destination site and reads from the source site. A token bucket decides when each read may start.

</div>
</div>

When a link runs slow, TCKestrel **doesn’t add jobs**. The gap shows up in the metrics, and the job count stays at the plan. More jobs would push harder on a struggling source and overshoot once it recovers. This split explains most of the design.

**About the names:** TC stands for ThroughputController, and Xrd for XRootD.

## Where to go next

<ul class="reading">
<li><a href="architecture.html">Architecture</a><span>Follow one cell of the table through the catalog, the batch queue and the network, and see who owns each piece of state.</span></li>
<li><a href="rate-control.html">Rate control</a><span>Stall a network path in the simulator and watch the token bucket catch up.</span></li>
<li><a href="failures.html">Failures and recovery</a><span>Step through seven faults, recorded from the real control loop.</span></li>
<li><a href="decisions.html">Design decisions</a><span>What was chosen, what it costs, and where the design stops.</span></li>
<li><a href="campaign.html">Run a campaign</a><span>Try the whole controller on a laptop, then run it against a real pool.</span></li>
</ul>
