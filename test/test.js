// node test/test.js
// Determinism, the node state machine, the spot fallback in slurm_scaling.py, and each reaper rule of Part 4.
"use strict";
const assert = require("assert");
const G = require("../sim.js");
require("../predict.js");

const tests = [];
const test = (name, fn) => tests.push([name, fn]);

// A cluster with no workload and no random faults, for driving one node by hand.
const QUIET = { hangPct: 0, apiPct: 0, icePct: 0, reclaimRate: 0, rateBatch: 0, rateHighmem: 0, rateOndemand: 0 };
function quiet(extra) { return new G.Sim({ preset: "calm", seed: "TEST", cfg: Object.assign({}, QUIET, extra || {}) }); }
function track(sim) {
  const seen = [];
  const set = sim.setState.bind(sim);
  sim.setState = (node, s) => { seen.push([node.name, s, sim.t]); set(node, s); };
  return seen;
}
const statesOf = (seen, name) => seen.filter((x) => x[0] === name).map((x) => x[1]);
const lines = (sim, src) => sim.log.filter((l) => !src || l.src === src).map((l) => l.text);
function fingerprint(sim) {
  return JSON.stringify({ log: sim.log.map((l) => [l.t, l.src, l.text]), n: sim.n, series: sim.series });
}

/* ---------- determinism ---------- */
for (const p of G.PRESETS) {
  test(`determinism: preset ${p.key} with its seed gives the same event log twice`, () => {
    const a = new G.Sim({ preset: p.key }), b = new G.Sim({ preset: p.key });
    a.runUntil(14 * 3600); b.runUntil(14 * 3600);
    assert.ok(a.log.length > 50, "the run writes log lines");
    assert.strictEqual(fingerprint(a), fingerprint(b));
    assert.deepStrictEqual(a.hours, b.hours);
  });
}
test("determinism: a run advanced in many small steps matches one run in a single step", () => {
  const a = new G.Sim({ preset: "crunch" }), b = new G.Sim({ preset: "crunch" });
  a.runUntil(6 * 3600);
  for (let t = 0; t <= 6 * 3600; t += 7.3) b.runUntil(t);
  b.runUntil(6 * 3600);
  assert.strictEqual(fingerprint(a), fingerprint(b));
  for (const k of G.HOURS) assert.ok(Math.abs(a.hours[k] - b.hours[k]) <= 1e-9 * a.hours[k], `${k} hours differ only by rounding`);
});
test("determinism: another seed gives another run", () => {
  const a = new G.Sim({ preset: "calm" }), b = new G.Sim({ preset: "calm", seed: "OTHER-SEED" });
  a.runUntil(6 * 3600); b.runUntil(6 * 3600);
  assert.notStrictEqual(fingerprint(a), fingerprint(b));
});
test("bookkeeping: instance-hour categories add up and every job is accounted for", () => {
  for (const p of G.PRESETS) {
    const s = new G.Sim({ preset: p.key });
    for (let h = 1; h <= 12; h++) {
      s.runUntil(h * 3600);
      const st = s.status();
      assert.ok(st.hoursAddUp, `${p.key} at hour ${h}: ${st.hoursSum} against ${st.hoursTotal}`);
      assert.ok(st.jobsAccounted, `${p.key} at hour ${h}`);
    }
  }
});

/* ---------- node state machine ---------- */
test("state machine: powered down, powering up, allocated, idle, powering down, powered down", () => {
  const s = quiet(), seen = track(s);
  const job = s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.runUntil(4 * 3600);
  assert.deepStrictEqual(statesOf(seen, "batch-small001"), ["POWERING_UP", "ALLOCATED", "IDLE", "POWERING_DOWN", "POWERED_DOWN"]);
  const t = Object.fromEntries(seen.filter((x) => x[0] === "batch-small001").map((x) => [x[1], x[2]]));
  assert.ok(Math.abs(t.POWERING_DOWN - t.IDLE - 300) < 1e-9, "SuspendTime is 300 s");
  assert.ok(Math.abs(t.POWERED_DOWN - t.POWERING_DOWN - 60) < 1e-9, "SuspendTimeout is 60 s");
  assert.ok(Math.abs(t.IDLE - t.ALLOCATED - 600) < 1e-9, "the job ran for its 600 s");
  assert.strictEqual(job.state, "COMPLETED");
  assert.strictEqual(s.n.completed, 1);
  const ids = s.instances.map((i) => i.endBy);
  assert.deepStrictEqual(ids, ["suspend"]);
  assert.deepStrictEqual(lines(s, "scaling").filter((l) => / (resume|suspend) /.test(l)).map((l) => l.slice(20)),
    ["resume batch-small001", "suspend batch-small001"]);
});
test("state machine: Weight picks the smallest pool whose nodes have the CPUs", () => {
  const s = quiet();
  s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.submit("batch", { cpus: 12, nodes: 2, dur: 600 });
  s.submit("batch", { cpus: 24, nodes: 1, dur: 600 });
  s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.runUntil(2);
  const up = s.nodes.filter((n) => n.state === "POWERING_UP").map((n) => n.name);
  assert.deepStrictEqual(up, ["batch-small001", "batch-medium001", "batch-medium002", "batch-large001"]);
  assert.strictEqual(s.byName.get("batch-small001").jobs.length, 2, "two 2-CPU jobs share one 4-CPU node");
});
test("state machine: a job waits for every node of its allocation to register", () => {
  const s = quiet(), seen = track(s);
  const job = s.submit("batch", { cpus: 2, nodes: 4, dur: 600 });
  s.runUntil(3600);
  const regs = seen.filter((x) => x[1] === "ALLOCATED").map((x) => x[2]);
  assert.strictEqual(regs.length, 4);
  assert.strictEqual(job.startT, Math.max(...regs));
});
test("state machine: a boot that hangs passes ResumeTimeout, the node goes DOWN and the job is requeued", () => {
  const s = quiet({ hangPct: 100 }), seen = track(s);
  const job = s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.runUntil(19 * 60);
  const n1 = s.byName.get("batch-small001");
  assert.strictEqual(n1.state, "DOWN");
  assert.strictEqual(n1.reason, "ResumeTimeout");
  const up = seen.find((x) => x[0] === "batch-small001" && x[1] === "POWERING_UP")[2];
  const down = seen.find((x) => x[0] === "batch-small001" && x[1] === "DOWN")[2];
  assert.ok(Math.abs(down - up - 900) < 1e-9, "ResumeTimeout is 900 s");
  assert.ok(job.requeues >= 1);
  assert.ok(lines(s, "slurmctld").some((l) => /batch-small001 not resumed by ResumeTimeout\(900\)/.test(l)));
  assert.ok(s.instances[0].hung && s.instances[0].state === "running", "the hung instance keeps running");
});
test("state machine: a reclaimed spot instance leaves the node up until SlurmdTimeout, then DOWN", () => {
  const s = quiet();
  const job = s.submit("batch", { cpus: 2, nodes: 1, dur: 6 * 3600 });
  s.runUntil(3600);
  assert.strictEqual(job.state, "RUNNING");
  s.setCfg("reclaimRate", 1e9);
  s.runUntil(3600 + 61);
  s.setCfg("reclaimRate", 0);
  const node = s.byName.get(s.instances[0].name);
  assert.strictEqual(s.instances[0].endBy, "spot reclaim");
  assert.strictEqual(node.state, "ALLOCATED", "slurmctld has not noticed yet");
  s.runUntil(3600 + 60 + G.SLURMD_TIMEOUT + 1);
  assert.strictEqual(node.reason, "Not responding");
  assert.strictEqual(job.requeues, 1);
});

/* ---------- slurm_scaling.py ---------- */
test("slurm_scaling.py: no spot capacity falls back to on-demand", () => {
  const s = quiet({ icePct: 100 });
  s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.runUntil(60);
  const L = lines(s, "scaling");
  assert.ok(L.indexOf("batch-small001: no spot capacity for m7i.xlarge, trying on-demand") >= 0, L.join("\n"));
  assert.ok(L.some((l) => /^batch-small001: started i-0[0-9a-f]{16} \(m7i\.xlarge, on-demand\)$/.test(l)), L.join("\n"));
  assert.strictEqual(s.instances.length, 1);
  assert.strictEqual(s.instances[0].market, "on-demand");
  assert.ok(s.instances[0].fallback);
  assert.strictEqual(s.n.fallbacks, 1);
});
test("slurm_scaling.py: the on-demand pool never asks for spot", () => {
  const s = quiet({ icePct: 100 });
  s.submit("ondemand", { cpus: 16, nodes: 1, dur: 600 });
  s.runUntil(60);
  const L = lines(s, "scaling");
  assert.ok(!L.some((l) => /no spot capacity/.test(l)));
  assert.ok(L.some((l) => /^ondemand001: started i-\w+ \(m7i\.4xlarge, on-demand\)$/.test(l)));
  assert.strictEqual(s.instances[0].fallback, false);
});
test("slurm_scaling.py: a spot launch with capacity stays on spot", () => {
  const s = quiet();
  s.submit("highmem", { cpus: 32, nodes: 1, dur: 600 });
  s.runUntil(60);
  assert.ok(lines(s, "scaling").some((l) => /^highmem001: started i-\w+ \(r7i\.8xlarge, spot\)$/.test(l)));
});
test("slurm_scaling.py: five throttled attempts raise, and slurm_resume.sh logs FAILED", () => {
  const s = quiet({ apiPct: 100 });
  s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.runUntil(300);
  const L = lines(s, "scaling");
  assert.ok(L.some((l) => /^botocore\.exceptions\.ClientError: An error occurred \(RequestLimitExceeded\) when calling the DescribeInstances operation \(reached max retries: 4\)/.test(l)), L.join("\n"));
  assert.ok(L.some((l) => / resume batch-small001 FAILED$/.test(l)));
  assert.strictEqual(s.instances.length, 0);
  assert.strictEqual(s.n.throttles, 5);
  assert.ok(s.status().faults.scriptFailed);
});
test("slurm_scaling.py up: an instance already pending means no second launch", () => {
  const s = quiet();
  s.ec2Run("batch-small001", "m7i.xlarge", true, false);
  s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.runUntil(30);
  assert.ok(lines(s, "scaling").indexOf("batch-small001: an instance is already starting") >= 0);
  assert.strictEqual(s.instances.length, 1);
});
test("slurm_scaling.py up: a leftover running instance is terminated before the launch", () => {
  const s = quiet();
  const old = s.ec2Run("batch-small001", "m7i.xlarge", true, false);
  s.runUntil(200);
  assert.strictEqual(old.state, "running");
  s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.runUntil(230);
  assert.strictEqual(old.state, "terminated");
  assert.strictEqual(old.endBy, "leftover");
  assert.ok(lines(s, "scaling").indexOf(`batch-small001: terminated ${old.id}`) >= 0);
  assert.strictEqual(s.instances.length, 2);
});

/* ---------- the reaper, one rule at a time ---------- */
function reapOnce(s) { const runs = s.reaper.runs; s.runUntil(s.reaper.next + 30); assert.strictEqual(s.reaper.runs, runs + 1); }
test("reaper: an instance whose Name tag matches no Slurm node is terminated", () => {
  const s = quiet();
  const stray = s.ec2Run("ghost001", "m7i.xlarge", false, false);
  reapOnce(s);
  assert.strictEqual(stray.endBy, "reaper");
  assert.ok(lines(s, "reaper").indexOf(`ghost001: terminated ${stray.id}`) >= 0);
});
test("reaper: an instance behind a powered-down node is terminated", () => {
  const s = quiet();
  const stray = s.ec2Run("batch-small007", "m7i.xlarge", true, false);
  s.runUntil(200);
  assert.strictEqual(s.byName.get("batch-small007").state, "POWERED_DOWN");
  reapOnce(s);
  assert.strictEqual(stray.endBy, "reaper");
  assert.ok(lines(s, "reaper").indexOf(`batch-small007: terminated ${stray.id}`) >= 0);
});
test("reaper: a down node with an instance is handed back to Slurm, and slurm_suspend.sh terminates the instance", () => {
  const s = quiet({ hangPct: 100 });
  s.submit("batch", { cpus: 2, nodes: 1, dur: 600 });
  s.runUntil(16 * 60);
  const node = s.byName.get("batch-small001");
  assert.strictEqual(node.state, "DOWN");
  s.setCfg("hangPct", 0);
  s.setCfg("rateBatch", 0);
  reapOnce(s);
  assert.ok(lines(s, "reaper").indexOf("batch-small001: handed back to Slurm to power down") >= 0);
  const hung = s.instances.find((i) => i.name === "batch-small001");
  assert.strictEqual(hung.endBy, "suspend");
  assert.ok(["POWERING_DOWN", "POWERED_DOWN", "POWERING_UP", "ALLOCATED"].indexOf(node.state) >= 0);
});
test("reaper: a down node with no instance is handed back to Slurm", () => {
  const s = quiet();
  const node = s.byName.get("highmem003");
  s.nodeDown(node, "Not responding");
  reapOnce(s);
  assert.ok(lines(s, "reaper").indexOf("highmem003: handed back to Slurm to power down") >= 0);
  s.runUntil(s.t + 120);
  assert.strictEqual(node.state, "POWERED_DOWN");
});
test("reaper: a drained node is left alone, down or powered down", () => {
  const s = quiet();
  const a = s.byName.get("highmem001"), b = s.byName.get("highmem002");
  a.drain = true; b.drain = true;
  s.nodeDown(a, "Not responding");
  const inst = s.ec2Run("highmem002", "r7i.8xlarge", true, false);
  reapOnce(s);
  assert.strictEqual(a.state, "DOWN");
  assert.strictEqual(inst.state, "running");
  assert.strictEqual(lines(s, "reaper").length, 0);
});
test("reaper: healthy pairs are left alone", () => {
  const s = quiet();
  s.submit("batch", { cpus: 2, nodes: 1, dur: 3 * 3600 });
  s.runUntil(19 * 60 + 58);
  s.submit("highmem", { cpus: 32, nodes: 1, dur: 600 });
  s.runUntil(20 * 60 + 30);
  assert.strictEqual(s.reaper.runs, 1);
  assert.strictEqual(s.byName.get("batch-small001").state, "ALLOCATED");
  assert.strictEqual(s.byName.get("highmem001").state, "POWERING_UP");
  assert.strictEqual(lines(s, "reaper").length, 0);
  assert.ok(s.instances.every((i) => i.state !== "terminated"));
});
test("reaper: a throttled call that runs out of attempts ends the run with a traceback line", () => {
  const s = quiet({ apiPct: 100 });
  reapOnce(s);
  assert.ok(s.reaper.failed);
  assert.ok(/^botocore\.exceptions\.ClientError: .*DescribeInstances/.test(lines(s, "reaper")[0]));
});
test("reaper: runs follow the cron schedule */20", () => {
  const s = quiet();
  const runs = [];
  const run = s.runReaper.bind(s);
  s.runReaper = () => { runs.push(s.t); run(); };
  s.runUntil(2 * 3600);
  assert.deepStrictEqual(runs, [1200, 2400, 3600, 4800, 6000, 7200]);
});

/* ---------- predictions ---------- */
test("predict.js: one call with no throttling takes one attempt and never fails; with every attempt throttled, five attempts and a failure", () => {
  const a = G.predict.apiCall(0), b = G.predict.apiCall(1);
  assert.strictEqual(a.fail, 0); assert.strictEqual(a.attempts, 1);
  assert.ok(Math.abs(a.seconds - G.predict.LATENCY) < 1e-12);
  assert.strictEqual(b.fail, 1); assert.strictEqual(b.attempts, 5);
  assert.ok(Math.abs(b.seconds - (5 * G.predict.LATENCY + (1 + 2 + 4 + 8))) < 1e-9);
});
test("predict.js: the share of resumes that end DOWN matches a simulated day", () => {
  for (const key of ["calm", "slowboot", "flaky"]) {
    const s = new G.Sim({ preset: key });
    s.runUntil(86400);
    const p = G.predict.resumeMiss(s.cfg).total, m = s.n.resumeTimeouts / s.n.resumes;
    const tol = 3 * Math.sqrt((p * (1 - p)) / s.n.resumes) + 0.01;
    assert.ok(Math.abs(m - p) <= tol, `${key}: measured ${m.toFixed(3)}, predicted ${p.toFixed(3)}, ${s.n.resumes} resumes`);
  }
});
test("predict.js: seconds per name in slurm_resume.sh match the simulation at a 50 % throttle rate", () => {
  const s = new G.Sim({ preset: "burst" });
  s.runUntil(10 * 3600);
  const m = s.n.resumeNodeSum / s.n.resumeNodes, p = G.predict.resumeNode(0.5).seconds;
  assert.ok(s.n.resumeNodes > 50 && Math.abs(m - p) / p < 0.15, `measured ${m.toFixed(2)} s, predicted ${p.toFixed(2)} s over ${s.n.resumeNodes} names`);
});

/* ---------- runner ---------- */
let failed = 0;
for (const [name, fn] of tests) {
  try { fn(); console.log("ok   " + name); }
  catch (err) { failed++; console.log("FAIL " + name + "\n     " + String(err && err.message).split("\n").join("\n     ")); }
}
console.log(`\n${tests.length - failed} of ${tests.length} tests pass`);
process.exit(failed ? 1 : 0);
