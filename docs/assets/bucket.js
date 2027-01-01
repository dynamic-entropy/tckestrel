// A simplified model of one xrdhover job: a token bucket in front of reads that
// share one network path. The refill, opening credit, cap and session limit are
// xrdhover's. The path is idealised, with no latency, timeouts or failed reads.
globalThis.Bucket = {
  READ: 16 * 1024 * 1024,
  CAP_S: 20,
  SESSIONS: 16,
  STALL_AT: 60,
  END: 240,

  // target in bit/s, path as a multiple of it, stall in seconds.
  simulate({ target, path, stall }) {
    const dt = 0.05, rate = target / 8, cap = rate * this.CAP_S;
    let tokens = this.READ, waiting = [], total = 0;
    const arrived = [0], seconds = [];
    for (let step = 1; step <= Math.round(this.END / dt); step++) {
      const now = step * dt;
      tokens = Math.min(cap, tokens + rate * dt);
      while (tokens >= this.READ && waiting.length < this.SESSIONS) {
        tokens -= this.READ;
        waiting.push(this.READ);
      }
      const stalled = now > this.STALL_AT && now <= this.STALL_AT + stall;
      let budget = stalled ? 0 : rate * path * dt;
      while (budget > 0 && waiting.length) {
        const part = Math.min(budget, waiting[0]);
        waiting[0] -= part;
        budget -= part;
        total += part;
        if (waiting[0] <= 0) waiting.shift();
      }
      arrived.push(total);
      if (step % Math.round(1 / dt) === 0) {
        const from = Math.max(0, step - Math.round(10 / dt));
        seconds.push({
          t: Math.round(now),
          rate: (total - arrived[from]) * 8 / ((step - from) * dt), // 10 s mean
          credit: tokens / rate,
          waiting: waiting.length,
        });
      }
    }
    return { seconds, total, planned: rate * this.END };
  },
};
