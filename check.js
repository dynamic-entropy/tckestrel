// node check.js: the page's arithmetic against the Python planner, and the
// bucket model against the limits it has to respect.
const assert = require("node:assert/strict");
require("./docs/assets/plan.js");
require("./docs/assets/bucket.js");

const cases = require("./docs/data/plan-cases.json");
for (const c of cases) {
  const jobs = Plan.jobs(c.rate, c.job);
  assert.equal(jobs, c.jobs, JSON.stringify(c));
  if (!jobs) continue;
  const walls = [...Array(jobs).keys()].map((i) => Plan.wall(i, jobs));
  assert.deepEqual([walls[0], walls[Math.floor(jobs / 2)], walls.at(-1)], c.walls);
  const bytes = walls.map((w) => Plan.bytes(c.job, w));
  assert.deepEqual([bytes[0], bytes.at(-1)], c.bytes);
  assert.equal(bytes.reduce((a, b) => a + b), c.total);
}

for (const target of [1e8, 4e8, 1e9]) {
  const run = (path, stall) => Bucket.simulate({ target, path, stall });
  for (const path of [0.8, 2, 10]) for (const stall of [0, 10, 30, 60]) {
    const { seconds, total, planned } = run(path, stall);
    assert(seconds.every((s) => s.credit <= Bucket.CAP_S + 1e-6 && s.waiting <= Bucket.SESSIONS));
    assert(total <= planned + Bucket.READ, "the bucket never lets more through than the plan");
  }
  assert(run(10, 0).total / run(10, 0).planned > 0.98, "a fast path holds the target");
  assert(run(10, 10).total / run(10, 10).planned > 0.98, "a short stall is made up");
  assert(run(0.8, 0).total / run(0.8, 0).planned < 0.82, "a slow path stays below the target");
}
assert(Bucket.simulate({ target: 1e9, path: 10, stall: 60 }).total
  < 0.95 * Bucket.simulate({ target: 1e9, path: 10, stall: 0 }).total, "a long stall loses data");
console.log(`checked ${cases.length} plans and the bucket model`);
