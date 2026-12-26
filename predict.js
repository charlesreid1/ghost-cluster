// Closed-form and fixed-seed predictions from the settings alone, for the settings bays:
// boot time, throttled API calls, spot instances, the reaper and the offered load.
(function (root) {
  "use strict";
  if (typeof module !== "undefined" && typeof require === "function") { require("./rng.js"); require("./cluster.js"); }
  const G = root.Ghost;
  const { Rng, BOOT_STEPS, POOLS, WORKLOADS } = G;

  // The same constants as sim.js
  const LATENCY = (0.08 + 0.35) / 2;    // mean seconds per EC2 API attempt
  const PY_START = (0.4 + 0.9) / 2;     // mean seconds for slurm_scaling.py to start
  const FLUSH = 1;                      // slurmctld gathers resume requests for one second
  const ATTEMPTS = 5, MAX_BACKOFF = 20, BOOT_SIGMA = 0.4, SAMPLES = 4000;

  const cache = new Map();
  // Boot times to a registered slurmd, drawn from the step model with a fixed seed, sorted
  function bootSamples(bootMin) {
    if (cache.has(bootMin)) return cache.get(bootMin);
    const rng = new Rng("boot-prediction"), mean = bootMin * 60, xs = [];
    for (let k = 0; k < SAMPLES; k++) {
      let s = 0;
      for (const st of BOOT_STEPS) s += rng.lognormalMean(st.share * mean, BOOT_SIGMA);
      xs.push(s);
    }
    xs.sort((a, b) => a - b);
    if (cache.size > 64) cache.clear();
    cache.set(bootMin, xs);
    return xs;
  }
  const quantile = (xs, q) => xs[Math.min(xs.length - 1, Math.floor(xs.length * q))];
  function above(xs, x) {
    let lo = 0, hi = xs.length;
    while (lo < hi) { const m = (lo + hi) >> 1; if (xs[m] <= x) lo = m + 1; else hi = m; }
    return (xs.length - lo) / xs.length;
  }

  function boot(bootMin) {
    const xs = bootSamples(bootMin), mean = bootMin * 60;
    let v = 0;
    for (const x of xs) v += (x - mean) * (x - mean);
    return { mean, sd: Math.sqrt(v / xs.length), p50: quantile(xs, 0.5), p99: quantile(xs, 0.99),
      steps: BOOT_STEPS.map((s) => ({ name: s.name, mean: s.share * mean })) };
  }

  // One boto3 call with throttle chance p per attempt: attempt k happens with chance p^(k-1),
  // and a throttled attempt k < 5 waits a backoff with mean min(20, 2^k) / 2.
  function apiCall(p) {
    let attempts = 0, wait = 0;
    for (let k = 1; k <= ATTEMPTS; k++) {
      attempts += Math.pow(p, k - 1);
      if (k < ATTEMPTS) wait += Math.pow(p, k) * Math.min(MAX_BACKOFF, Math.pow(2, k)) / 2;
    }
    return { fail: Math.pow(p, ATTEMPTS), attempts, seconds: attempts * LATENCY + wait };
  }
  // slurm_scaling.py up for one node with no leftover instance: describe, describe, run_instances.
  // A call that fails ends the node's turn.
  function resumeNode(p) {
    const c = apiCall(p), ok = 1 - c.fail;
    return { seconds: PY_START + c.seconds * (1 + ok + ok * ok), fail: 1 - ok * ok * ok, call: c };
  }

  // Share of resumes that end DOWN at ResumeTimeout: boots slower than the deadline, less the
  // script's lead for a hostlist of one name, plus hung boots and failed scripts.
  function resumeMiss(cfg) {
    const xs = bootSamples(cfg.bootMin), node = resumeNode(cfg.apiPct / 100);
    const lead = FLUSH + node.seconds;
    const slow = above(xs, cfg.resumeTimeout - lead), hang = cfg.hangPct / 100;
    const total = node.fail + (1 - node.fail) * (hang + (1 - hang) * slow);
    return { slow, hang, scriptFail: node.fail, total, lead };
  }

  function spot(cfg) {
    const r = cfg.reclaimRate, hit = (h) => 1 - Math.exp(-r * h);
    return { fallback: cfg.icePct / 100, lifetime: r > 0 ? 1 / r : Infinity,
      batch: hit(WORKLOADS.batch.mean / 3600), highmem: hit(WORKLOADS.highmem.mean / 3600) };
  }

  // Time from DOWN to the reaper's hand-back, for a node that goes DOWN at a random moment
  function reaper(cfg) { return { meanWait: cfg.reaperMin * 30, maxWait: cfg.reaperMin * 60 }; }

  // CPUs a partition keeps busy on average (Little's law): arrival rate times CPU-hours per job
  function load(cfg) {
    const mean = (pairs) => { let s = 0, w = 0; for (const [v, x] of pairs) { s += v * x; w += x; } return s / w; };
    return G.PARTITIONS.map((part) => {
      const spec = WORKLOADS[part], rate = cfg["rate" + part[0].toUpperCase() + part.slice(1)];
      const cpus = mean(spec.cpus) * mean(spec.nodes), hours = spec.mean / 3600;
      const capacity = POOLS.filter((p) => p.part === part).reduce((s, p) => s + p.count * p.cpus, 0);
      const busy = rate * cpus * hours;
      return { part, rate, cpus, hours, busy, capacity, share: busy / capacity };
    });
  }

  G.predict = { bootSamples, boot, apiCall, resumeNode, resumeMiss, spot, reaper, load, above, quantile, LATENCY, PY_START, FLUSH };
  if (typeof module !== "undefined") module.exports = G;
})(typeof globalThis !== "undefined" ? globalThis : this);
