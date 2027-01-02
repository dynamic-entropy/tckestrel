---
hide: [toc]
---
# Failures and recovery

Choose a fault and step through it. Each screen is one pass of the control loop, on a link planned at 0.6 Gbps with six jobs.

<div class="live" id="faults" data-live="faults">Loading the scenarios…</div>

The decisions and log lines come from TCKestrel’s own code, run against a simulated queue. [How they’re recorded](testing.md#scenarios)

[[transcript]]

## One pass, every time

The same steps handle a cold start, a crash and a quiet minute:

1. Read the plan.
2. Ask HTCondor which jobs exist.
3. Remove jobs that don’t belong.
4. Submit the slots that are empty.
5. Write metrics, then sleep for 60 seconds.

There’s no separate recovery mode. A restarted controller does what it does every minute, which means the recovery path is also the best tested one.

## Unknown is a real outcome

A command that times out may or may not have worked. TCKestrel treats that as a third outcome, next to success and failure. It records nothing, ends the pass, and lets the next look at the queue settle the question.

An error on one link is different. TCKestrel notes it and carries on with the other links. The pass still counts as failed in the metrics, so someone can be alerted.

## Is it the worker, the files or the link?

A job that dies during setup has three likely causes, and each calls for a different response.

| Evidence | Likely cause | Response |
| --- | --- | --- |
| Failures on one worker, others healthy | That machine | Keep going. Another worker will pick the slot up. |
| The same slot fails three times | Its files | Rest that slot for 15 minutes. |
| Several slots fail on several workers, outnumbering healthy ones | The payload or the site | Stop the link. |

Counting distinct workers and slots matters more than counting failures. A broken machine accepts a new job every few seconds and can produce hundreds of failures alone.

## Stopping a link, and trying again

[[diagram breaker]]

This is a circuit breaker. Testing with three jobs keeps a link that’s still broken from burning through hundreds of slots every 15 minutes.

??? info "In the code"

    - Which links stop: [`_setup_is_broken`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/controller.py#L717)
    - Probing and reopening: [`setup_stop`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/controller.py#L685)
    - Which slots wait: [`waiting_indexes`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/controller.py#L642)
    - Errors kept to one link: [`_LinkErrors`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/run.py#L166)
    - Adopting an edit: [`poll`](https://github.com/dynamic-entropy/tckestrel/blob/7d528fb/src/tckestrel/desired.py#L216)
