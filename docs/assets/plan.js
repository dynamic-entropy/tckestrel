// The arithmetic of TCKestrel's planner (src/tckestrel/plan.py, config.py).
// check.js compares it with answers recorded from the Python code.
globalThis.Plan = {
  BASE_S: 8000,
  SPREAD_S: 1800,

  // Jobs of one rate that add up to the link rate. null when they can't.
  jobs(rate, jobRate) {
    const ratio = rate / jobRate, count = Math.round(ratio);
    return count >= 1 && Math.abs(ratio - count) <= 1e-6 ? count : null;
  },

  // Seconds that job `index` of `count` runs. End times spread over 30 minutes.
  wall(index, count) {
    return this.BASE_S + (count > 1 ? Math.floor(index * this.SPREAD_S / (count - 1)) : 0);
  },

  // Bytes that keep a job busy for its whole run.
  bytes(jobRate, wall) {
    return Math.round(jobRate * 1e9 * wall / 8);
  },
};
