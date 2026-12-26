// The discrete-event simulation of the Part 5 cluster: slurmctld with power saving, the Part 4
// scripts as processes that wait on simulated EC2 calls, the reaper on its cron schedule, and EC2.
// Every random draw comes from a generator named by the seed, so a preset and a seed replay one run.
(function (root) {
  "use strict";
  if (typeof module !== "undefined" && typeof require === "function") { require("./rng.js"); require("./cluster.js"); }
  const G = root.Ghost;
  const { Rng, POOLS, PARTITIONS, WORKLOADS, BOOT_STEPS, USER_DATA_FROM, PRESETS } = G;

  const CLUSTER = "example";
  const T0 = Date.UTC(2024, 10, 4);    // the controller's clock starts at 2024-11-04 00:00:00
  const SLURMD_TIMEOUT = 300;          // Slurm's default SlurmdTimeout
  const MAX_ATTEMPTS = 5;              // Config(retries={"max_attempts": 5, "mode": "standard"})
  const MAX_BACKOFF = 20;              // seconds, the cap on one boto3 standard-mode backoff
  const BOOT_SIGMA = 0.4;              // spread of each boot step's lognormal duration
  const SAMPLE = 60;                   // seconds between samples of the node counts
  const LOG_CAP = 60000;
  const LIGHTS = ["off", "init", "idle", "run", "err", "term"];
  const LIGHT_OF = { POWERED_DOWN: "off", POWERING_UP: "init", IDLE: "idle", ALLOCATED: "run", DOWN: "err", POWERING_DOWN: "term" };
  const HOURS = ["jobs", "boot", "idle", "stranded"];
  const RANK = { IDLE: 0, ALLOCATED: 0, POWERING_UP: 1, POWERED_DOWN: 2 };

  const pad3 = (i) => String(i).padStart(3, "0");
  const iso = (t) => new Date(T0 + Math.floor(t * 1000)).toISOString();
  const stamp = (t) => iso(t).slice(0, 19).replace("T", " ");    // date '+%F %T'
  const ctldStamp = (t) => "[" + iso(t).slice(0, 23) + "]";
  const rateKey = (part) => "rate" + part[0].toUpperCase() + part.slice(1);

  class ClientError extends Error {
    constructor(code, op, msg, retries) {
      super(`An error occurred (${code}) when calling the ${op} operation${retries ? ` (reached max retries: ${retries})` : ""}: ${msg}`);
      this.code = code;
    }
    get logText() { return "botocore.exceptions.ClientError: " + this.message; }
  }

  // Events ordered by time, then by the order they were scheduled.
  class Heap {
    constructor() { this.a = []; }
    get size() { return this.a.length; }
    peek() { return this.a[0]; }
    static less(x, y) { return x.t < y.t || (x.t === y.t && x.seq < y.seq); }
    push(e) {
      const a = this.a; a.push(e);
      let i = a.length - 1;
      while (i > 0) { const p = (i - 1) >> 1; if (!Heap.less(a[i], a[p])) break; [a[i], a[p]] = [a[p], a[i]]; i = p; }
    }
    pop() {
      const a = this.a, top = a[0], last = a.pop();
      if (a.length) {
        a[0] = last;
        for (let i = 0; ;) {
          const l = 2 * i + 1, r = l + 1; let m = i;
          if (l < a.length && Heap.less(a[l], a[m])) m = l;
          if (r < a.length && Heap.less(a[r], a[m])) m = r;
          if (m === i) break;
          [a[i], a[m]] = [a[m], a[i]]; i = m;
        }
      }
      return top;
    }
  }

  class Sim {
    constructor(opts) {
      opts = opts || {};
      const p = PRESETS.find((x) => x.key === opts.preset) || PRESETS[0];
      this.preset = p.key;
      this.seed = opts.seed || p.seed;
      this.cfg = Object.assign(G.presetCfg(p.key), opts.cfg || {});
      const r = (s) => new Rng(this.seed + "/" + s);
      this.rng = { batch: r("batch"), highmem: r("highmem"), ondemand: r("ondemand"), burst: r("burst"),
        ec2: r("ec2"), boot: r("boot"), api: r("api"), reclaim: r("reclaim"), py: r("py") };
      this.t = 0; this.seq = 0; this.events = 0; this.heap = new Heap();

      this.nodes = []; this.byName = new Map(); this.partNodes = {};
      for (const part of PARTITIONS) this.partNodes[part] = [];
      for (const pool of POOLS) {
        for (let i = 1; i <= pool.count; i++) {
          const n = { name: pool.prefix + pad3(i), pool, part: pool.part, idx: this.nodes.length, state: "POWERED_DOWN", reason: "",
            jobs: [], free: pool.cpus, drain: false, addr: null, since: 0, tok: 0, forced: false, failedResume: false, hist: [] };
          this.nodes.push(n); this.byName.set(n.name, n); this.partNodes[pool.part].push(n);
        }
      }

      this.instances = []; this.instById = new Map(); this.byTag = new Map(); this.live = new Set();
      this.jobs = new Map(); this.pending = []; this.nextJob = 1; this.schedQueued = false;
      this.queues = { resume: [], suspend: [] }; this.flushing = { resume: false, suspend: false };
      this.procs = new Set(); this.apiInFlight = 0;
      this.reaper = { tok: 0, next: 0, runs: 0, running: false, failed: false };
      this.arrTok = {};
      this.log = []; this.logTotal = 0;
      this.hours = { jobs: 0, boot: 0, idle: 0, stranded: 0 }; this.fallbackHours = 0; this.closedHours = 0;
      this.n = { submitted: 0, started: 0, completed: 0, waitSum: 0, requeues: 0, resumeTimeouts: 0, notResponding: 0, reclaims: 0,
        fallbacks: 0, scriptFailures: 0, throttles: 0, attempts: 0, launches: 0, spotTries: 0, reaperFixes: 0, hung: 0,
        resumes: 0, suspends: 0, boots: 0, bootSum: 0, downs: 0, downSum: 0, resumeNodes: 0, resumeNodeSum: 0 };
      this.bootTimes = [];
      this.recentDone = []; this.recentStarts = [];
      this.series = { t: [], pend: [] };
      for (const k of LIGHTS) this.series[k] = [];

      this.sample();
      for (const part of PARTITIONS) this.armArrival(part);
      this.armReaper();
      this.every(SAMPLE, () => this.sample());
      this.every(60, () => this.reclaimSweep());
      for (const a of p.actions || []) if (a.burst) this.at(a.at, () => this.burst(a.burst));
    }

    /* ---------- clock ---------- */
    at(t, fn) { this.heap.push({ t: Math.max(t, this.t), seq: this.seq++, fn }); }
    after(dt, fn) { this.at(this.t + dt, fn); }
    every(dt, fn) { const tick = () => { fn(); this.after(dt, tick); }; this.after(dt, tick); }

    // Runs every event up to tEnd. Returns false when maxEvents ran out first.
    runUntil(tEnd, maxEvents) {
      const cap = maxEvents === undefined ? Infinity : maxEvents;
      for (let k = 0; this.heap.size && this.heap.peek().t <= tEnd; k++) {
        if (k >= cap) return false;
        const e = this.heap.pop();
        this.advance(e.t);
        e.fn();
        this.events++;
      }
      this.advance(tEnd);
      return true;
    }

    // Instance-hours accrue in four categories between events.
    advance(t) {
      const dt = t - this.t;
      if (!(dt > 0)) return;
      for (const inst of this.live) {
        if (inst.state !== "running") continue;
        this.hours[this.category(inst)] += dt;
        if (inst.fallback) this.fallbackHours += dt;
      }
      this.t = t;
    }

    category(inst) {
      const node = this.byName.get(inst.name);
      if (!node) return "stranded";
      switch (node.state) {
        case "POWERING_UP": return inst.registered ? "stranded" : "boot";
        case "IDLE": case "ALLOCATED":
          if (node.addr !== inst.id) return "stranded";
          return node.jobs.some((id) => this.jobs.get(id).state === "RUNNING") ? "jobs" : "idle";
        case "POWERING_DOWN": return node.forced ? "stranded" : "idle";
        default: return "stranded";
      }
    }

    /* ---------- knobs ---------- */
    setCfg(key, v) {
      if (this.cfg[key] === v) return;
      this.cfg[key] = v;
      const rearm = { resumeTimeout: "POWERING_UP", suspendTime: "IDLE", suspendTimeout: "POWERING_DOWN" }[key];
      if (rearm) for (const n of this.nodes) if (n.state === rearm) this.armNode(n);
      if (key === "reaperMin") this.armReaper();
      for (const part of PARTITIONS) if (key === rateKey(part)) this.armArrival(part);
    }

    /* ---------- workload ---------- */
    drawJob(rng, spec) {
      const cpus = rng.weighted(spec.cpus), nodes = rng.weighted(spec.nodes);
      const dur = Math.min(12 * 3600, Math.max(120, rng.lognormalMean(spec.mean, spec.sigma)));
      return { cpus, nodes, dur };
    }
    submit(part, shape) {
      const job = { id: this.nextJob++, part, cpus: shape.cpus, nodes: shape.nodes, dur: shape.dur, submitT: this.t,
        state: "PENDING", alloc: [], tok: 0, requeues: 0, startT: -1 };
      this.jobs.set(job.id, job); this.pending.push(job.id); this.n.submitted++;
      this.requestSchedule();
      return job;
    }
    armArrival(part) {
      const tok = this.arrTok[part] = (this.arrTok[part] || 0) + 1;
      const rate = this.cfg[rateKey(part)];
      if (!(rate > 0)) return;
      const rng = this.rng[part];
      this.after(rng.exp(3600 / rate), () => {
        if (this.arrTok[part] !== tok) return;
        this.submit(part, this.drawJob(rng, WORKLOADS[part]));
        this.armArrival(part);
      });
    }
    burst(n) {
      const first = this.nextJob;
      for (let i = 0; i < n; i++) this.submit("batch", this.drawJob(this.rng.burst, WORKLOADS.burst));
      this.ctld(`sbatch: ${n} batch jobs submitted, JobId=${first} to JobId=${this.nextJob - 1}`);
    }

    /* ---------- slurmctld: scheduling ---------- */
    requestSchedule() {
      if (this.schedQueued) return;
      this.schedQueued = true;
      this.after(0, () => { this.schedQueued = false; this.schedule(); });
    }
    // First in, first out within each partition: a job that cannot start holds back the later jobs of its partition.
    schedule() {
      const blocked = new Set();
      for (const id of this.pending.slice()) {
        if (blocked.size === PARTITIONS.length) break;
        const job = this.jobs.get(id);
        if (blocked.has(job.part)) continue;
        const picked = this.pickNodes(job);
        if (picked) this.allocate(job, picked); else blocked.add(job.part);
      }
    }
    // The lowest Weight first, then nodes already up, then powered-down nodes, then by name.
    pickNodes(job) {
      const c = [];
      for (const node of this.partNodes[job.part]) {
        if (node.drain || !(node.state in RANK) || node.free < job.cpus) continue;
        c.push(node);
      }
      if (c.length < job.nodes) return null;
      c.sort((a, b) => a.pool.weight - b.pool.weight || RANK[a.state] - RANK[b.state] || a.idx - b.idx);
      return c.slice(0, job.nodes);
    }
    allocate(job, nodes) {
      this.pending.splice(this.pending.indexOf(job.id), 1);
      job.state = "CONFIGURING"; job.alloc = nodes.map((n) => n.name);
      for (const node of nodes) {
        node.jobs.push(job.id); node.free -= job.cpus;
        if (node.state === "POWERED_DOWN") {
          node.forced = false; node.failedResume = false; this.n.resumes++;
          this.setState(node, "POWERING_UP");
          this.note(node, `resume for JobId=${job.id}`);
          this.queueScript("resume", node.name);
        } else if (node.state === "IDLE") this.setState(node, "ALLOCATED");
      }
      this.maybeStart(job);
    }
    maybeStart(job) {
      if (!job || job.state !== "CONFIGURING") return;
      for (const name of job.alloc) if (this.byName.get(name).state !== "ALLOCATED") return;
      job.state = "RUNNING"; job.startT = this.t;
      this.n.started++; this.n.waitSum += this.t - job.submitT;
      this.recentStarts.push([this.t, this.t - job.submitT]);
      const tok = ++job.tok;
      // A job placed on a node whose instance AWS already took back never finishes.
      const alive = job.alloc.every((name) => { const i = this.instById.get(this.byName.get(name).addr); return i && i.state !== "terminated"; });
      if (alive) this.after(job.dur, () => { if (job.tok === tok) this.finish(job); });
    }
    finish(job) {
      job.state = "COMPLETED";
      this.release(job);
      this.jobs.delete(job.id);
      this.n.completed++; this.recentDone.push(this.t);
      this.requestSchedule();
    }
    release(job) {
      for (const name of job.alloc) {
        const node = this.byName.get(name), k = node.jobs.indexOf(job.id);
        if (k >= 0) { node.jobs.splice(k, 1); node.free += job.cpus; }
        if (node.state === "ALLOCATED" && node.jobs.length === 0) this.setState(node, "IDLE");
      }
      job.alloc = [];
    }
    requeue(job, node) {
      if (!job || job.state === "PENDING" || job.state === "COMPLETED") return;
      this.release(job);
      job.state = "PENDING"; job.tok++; job.requeues++; job.startT = -1;
      let i = this.pending.length;
      while (i > 0 && this.pending[i - 1] > job.id) i--;
      this.pending.splice(i, 0, job.id);
      this.n.requeues++;
      this.ctld(`Requeuing JobId=${job.id} after failure of node ${node.name}`, node.name);
      this.requestSchedule();
    }

    /* ---------- slurmctld: node states and power saving ---------- */
    setState(node, s) {
      if (node.state === "DOWN" && s !== "DOWN") { this.n.downs++; this.n.downSum += this.t - node.since; }
      node.state = s; node.since = this.t; this.armNode(node);
    }
    // One timer per node state: ResumeTimeout, SuspendTime or SuspendTimeout.
    armNode(node) {
      const tok = ++node.tok, c = this.cfg;
      let when = -1, fn = null;
      if (node.state === "POWERING_UP") { when = node.since + c.resumeTimeout; fn = () => this.resumeTimedOut(node); }
      else if (node.state === "IDLE") { when = node.since + c.suspendTime; fn = () => this.suspendNode(node, false); }
      else if (node.state === "POWERING_DOWN") { when = node.since + c.suspendTimeout; fn = () => this.poweredDown(node); }
      if (fn) this.at(when, () => { if (node.tok === tok) fn(); });
    }
    nodeDown(node, reason) {
      const jobs = node.jobs.map((id) => this.jobs.get(id));
      this.setState(node, "DOWN");
      node.reason = reason; node.addr = null;
      for (const job of jobs) this.requeue(job, node);
      node.jobs = []; node.free = node.pool.cpus;
      this.requestSchedule();
    }
    resumeTimedOut(node) {
      this.n.resumeTimeouts++;
      this.ctld(`error: node ${node.name} not resumed by ResumeTimeout(${this.cfg.resumeTimeout}), setting DOWN`, node.name);
      this.note(node, `no registration within ResumeTimeout (${this.cfg.resumeTimeout} s), set DOWN`);
      this.nodeDown(node, "ResumeTimeout");
    }
    suspendNode(node, forced) {
      for (const id of node.jobs.slice()) this.requeue(this.jobs.get(id), node);
      node.forced = forced; node.addr = null;
      if (!forced) this.n.suspends++;
      this.setState(node, "POWERING_DOWN");
      this.note(node, forced ? "State=POWER_DOWN_FORCE from the reaper" : `idle for SuspendTime (${this.cfg.suspendTime} s), suspend`);
      this.queueScript("suspend", node.name);
    }
    poweredDown(node) {
      node.forced = false; node.reason = ""; node.jobs = []; node.free = node.pool.cpus;
      this.setState(node, "POWERED_DOWN");
      this.note(node, "powered down");
      this.requestSchedule();
    }
    // slurmd's scontrol update from the worker user data
    register(inst) {
      const node = this.byName.get(inst.name);
      inst.regT = this.t;
      this.n.boots++; this.n.bootSum += this.t - inst.launchT;
      this.bootTimes.push(this.t - inst.launchT);
      if (this.bootTimes.length > 20000) this.bootTimes.splice(0, 5000);
      if (!node) return;
      if (node.state !== "POWERING_UP") { this.note(node, `slurmd on ${inst.id} registered while the node is ${node.state}, ignored`); return; }
      inst.registered = true; node.addr = inst.id; node.failedResume = false;
      this.note(node, `slurmd registered from ${inst.id}`);
      if (node.jobs.length) {
        this.setState(node, "ALLOCATED");
        for (const id of node.jobs.slice()) this.maybeStart(this.jobs.get(id));
      } else {
        this.setState(node, "IDLE");
        this.requestSchedule();
      }
    }

    /* ---------- the Part 4 scripts as processes ---------- */
    // slurmctld runs ResumeProgram or SuspendProgram about once a second with the nodes gathered since the last run.
    queueScript(kind, name) {
      this.queues[kind].push(name);
      if (this.flushing[kind]) return;
      this.flushing[kind] = true;
      this.after(1, () => {
        this.flushing[kind] = false;
        const proc = { kind, names: this.queues[kind].splice(0), i: 0 };
        this.spawn(proc, kind === "resume" ? this.resumeSh(proc) : this.suspendSh(proc));
      });
    }
    // A process is a generator that yields the seconds it waits.
    spawn(proc, gen, onError) {
      this.procs.add(proc);
      const step = () => {
        let r;
        try { r = gen.next(); } catch (err) { this.procs.delete(proc); if (onError) onError(err); else throw err; return; }
        if (r.done) { this.procs.delete(proc); return; }
        this.after(r.value, step);
      };
      step();
    }
    pyStart() { return this.rng.py.uniform(0.4, 0.9); }

    // /usr/sbin/slurm_resume.sh: one slurm_scaling.py call per node name, in hostlist order
    *resumeSh(proc) {
      for (; proc.i < proc.names.length; proc.i++) {
        const name = proc.names[proc.i];
        this.scaling(`${stamp(this.t)} resume ${name}`, name);
        const t0 = this.t;
        try {
          yield* this.scalingUp(name);
          this.n.resumeNodes++; this.n.resumeNodeSum += this.t - t0;
        } catch (err) {
          if (!(err instanceof ClientError)) throw err;
          this.scaling(err.logText, name);
          this.scaling(`${stamp(this.t)} resume ${name} FAILED`, name);
          this.n.scriptFailures++;
          const node = this.byName.get(name);
          if (node.state === "POWERING_UP") node.failedResume = true;
          this.note(node, "slurm_scaling.py up failed");
        }
      }
    }
    // /usr/sbin/slurm_suspend.sh
    *suspendSh(proc) {
      for (; proc.i < proc.names.length; proc.i++) {
        const name = proc.names[proc.i];
        this.scaling(`${stamp(this.t)} suspend ${name}`, name);
        try {
          yield* this.scalingDown(name);
        } catch (err) {
          if (!(err instanceof ClientError)) throw err;
          this.scaling(err.logText, name);
          this.scaling(`${stamp(this.t)} suspend ${name} FAILED`, name);
          this.n.scriptFailures++;
          this.note(this.byName.get(name), "slurm_scaling.py down failed");
        }
      }
    }
    // slurm_scaling.py NODE up
    *scalingUp(name) {
      yield this.pyStart();
      const starting = yield* this.describe(name, ["pending"]);
      if (starting.length) { this.scaling(`${name}: an instance is already starting`, name); return; }
      const leftovers = yield* this.describe(name, ["running", "stopping", "stopped"]);
      yield* this.terminate(name, leftovers, "scaling", "leftover");
      const pool = this.byName.get(name).pool;
      try {
        yield* this.launch(name, pool.type, pool.spot, false);
      } catch (err) {
        if (!pool.spot || err.code !== "InsufficientInstanceCapacity") throw err;
        this.scaling(`${name}: no spot capacity for ${pool.type}, trying on-demand`, name);
        this.n.fallbacks++;
        yield* this.launch(name, pool.type, false, true);
      }
    }
    // slurm_scaling.py NODE down
    *scalingDown(name) {
      yield this.pyStart();
      const ids = yield* this.describe(name, ["pending", "running", "stopping", "stopped"]);
      yield* this.terminate(name, ids, "scaling", "suspend");
    }
    *describe(name, states) {
      return yield* this.api("DescribeInstances", () =>
        (this.byTag.get(name) || []).filter((i) => i.cluster === CLUSTER && states.indexOf(i.state) >= 0).map((i) => i.id));
    }
    *terminate(name, ids, src, why) {
      if (!ids.length) return;
      yield* this.api("TerminateInstances", () => { for (const id of ids) this.ec2Terminate(this.instById.get(id), why); });
      this.out(src, `${name}: terminated ${ids.join(" ")}`, name);
    }
    *launch(name, type, spot, fallback) {
      const inst = yield* this.api("RunInstances", () => this.ec2Run(name, type, spot, fallback));
      this.scaling(`${name}: started ${inst.id} (${type}, ${spot ? "spot" : "on-demand"})`, name);
    }
    // One boto3 call in standard retry mode: a throttled attempt waits a jittered backoff and tries again.
    *api(op, fn) {
      for (let attempt = 1; ; attempt++) {
        this.apiInFlight++; this.n.attempts++;
        yield this.rng.api.uniform(0.08, 0.35);
        this.apiInFlight--;
        if (this.rng.api.chance(this.cfg.apiPct / 100)) {
          this.n.throttles++;
          if (attempt >= MAX_ATTEMPTS) throw new ClientError("RequestLimitExceeded", op, "Request limit exceeded.", MAX_ATTEMPTS - 1);
          yield this.rng.api.next() * Math.min(MAX_BACKOFF, Math.pow(2, attempt));
          continue;
        }
        return fn();
      }
    }

    /* ---------- the reaper ---------- */
    // cron: */N * * * *, so runs fall on whole multiples of the interval
    armReaper() {
      const tok = ++this.reaper.tok, P = this.cfg.reaperMin * 60;
      const next = (Math.floor(this.t / P + 1e-9) + 1) * P;
      this.reaper.next = next;
      this.at(next, () => { if (this.reaper.tok !== tok) return; this.runReaper(); this.armReaper(); });
    }
    runReaper() {
      const proc = { kind: "reaper", names: [], i: 0 };
      this.reaper.running = true;
      this.spawn(proc, this.reaperPy(), (err) => {
        if (!(err instanceof ClientError)) throw err;
        this.out("reaper", err.logText);
        this.reaper.failed = true; this.reaper.running = false; this.reaper.runs++;
      });
    }
    // /usr/sbin/slurm_reaper.py: EC2 first, then Slurm
    *reaperPy() {
      yield this.pyStart();
      const instances = yield* this.api("DescribeInstances", () => this.clusterInstances());
      const nodes = this.slurmNodes();
      for (const [name, st] of nodes) {
        const ids = instances.get(name) || [];
        instances.delete(name);
        if (st.drain) continue;
        if (st.down) {
          yield 0.05;
          this.powerDownForce(name);
          this.out("reaper", `${name}: handed back to Slurm to power down`, name);
          this.n.reaperFixes++;
        } else if (st.poweredDown && ids.length) {
          yield* this.terminate(name, ids, "reaper", "reaper");
          this.n.reaperFixes++;
        }
      }
      for (const [name, ids] of instances) {
        yield* this.terminate(name, ids, "reaper", "reaper");
        this.n.reaperFixes++;
      }
      this.reaper.failed = false; this.reaper.running = false; this.reaper.runs++;
    }
    // Name tag -> IDs of this cluster's pending and running instances
    clusterInstances() {
      const m = new Map();
      for (const i of this.live) {
        if (i.cluster !== CLUSTER) continue;
        if (!m.has(i.name)) m.set(i.name, []);
        m.get(i.name).push(i.id);
      }
      return m;
    }
    // scontrol show nodes: every node here is a CLOUD node
    slurmNodes() {
      const m = new Map();
      for (const n of this.nodes) m.set(n.name, { down: n.state === "DOWN", drain: n.drain, poweredDown: n.state === "POWERED_DOWN" });
      return m;
    }
    powerDownForce(name) {
      const node = this.byName.get(name);
      if (node) this.suspendNode(node, true);
    }

    /* ---------- EC2 ---------- */
    ec2Run(name, type, spot, fallback) {
      if (spot) this.n.spotTries++;
      if (spot && this.rng.ec2.chance(this.cfg.icePct / 100)) {
        throw new ClientError("InsufficientInstanceCapacity", "RunInstances", "There is no Spot capacity available that matches your request.");
      }
      const rng = this.rng.boot, mean = this.cfg.bootMin * 60;
      const inst = { id: "i-0" + this.rng.ec2.hex(16), name, cluster: CLUSTER, type, market: spot ? "spot" : "on-demand", fallback: !!fallback,
        state: "pending", launchT: this.t, runT: -1, endT: -1, regT: -1, endBy: "", step: 0, hang: -1, hung: false, registered: false,
        dur: BOOT_STEPS.map((s) => rng.lognormalMean(s.share * mean, BOOT_SIGMA)) };
      const h = rng.next(), k = rng.next();
      if (h < this.cfg.hangPct / 100) inst.hang = USER_DATA_FROM + Math.floor(k * (BOOT_STEPS.length - USER_DATA_FROM));
      this.instances.push(inst); this.instById.set(inst.id, inst); this.live.add(inst);
      if (!this.byTag.has(name)) this.byTag.set(name, []);
      this.byTag.get(name).push(inst);
      this.n.launches++;
      this.note(this.byName.get(name), `${inst.id} started (${type}, ${inst.market})`);
      this.after(inst.dur[0], () => this.bootStep(inst));
      return inst;
    }
    bootStep(inst) {
      if (inst.state === "terminated") return;
      inst.step++;
      if (inst.step === 1) { inst.state = "running"; inst.runT = this.t; }
      if (inst.step === BOOT_STEPS.length) { this.register(inst); return; }
      if (inst.hang === inst.step) {
        inst.hung = true; this.n.hung++;
        this.note(this.byName.get(inst.name), `${inst.id} stalled in user data: ${BOOT_STEPS[inst.step].name}`);
        return;
      }
      this.after(inst.dur[inst.step], () => this.bootStep(inst));
    }
    ec2Terminate(inst, why) {
      if (!inst || inst.state === "terminated") return;
      if (inst.runT >= 0) this.closedHours += this.t - inst.runT;
      inst.state = "terminated"; inst.endT = this.t; inst.endBy = why;
      this.live.delete(inst);
      this.note(this.byName.get(inst.name), `${inst.id} terminated (${why})`);
    }
    // AWS takes running spot instances back; the cluster's scripts ignore the two-minute warning.
    reclaimSweep() {
      const rate = this.cfg.reclaimRate;
      if (!(rate > 0)) return;
      const p = 1 - Math.exp(-rate * 60 / 3600);
      for (const inst of Array.from(this.live)) {
        if (inst.market !== "spot" || inst.state !== "running" || !this.rng.reclaim.chance(p)) continue;
        this.n.reclaims++;
        this.ec2Terminate(inst, "spot reclaim");
        const node = this.byName.get(inst.name);
        if (!node || node.addr !== inst.id || !(node.state === "IDLE" || node.state === "ALLOCATED")) continue;
        for (const id of node.jobs) this.jobs.get(id).tok++;
        this.after(SLURMD_TIMEOUT, () => {
          if (node.addr !== inst.id || !(node.state === "IDLE" || node.state === "ALLOCATED")) return;
          this.n.notResponding++;
          this.ctld(`error: Nodes ${node.name} not responding, setting DOWN`, node.name);
          this.note(node, `not responding for SlurmdTimeout (${SLURMD_TIMEOUT} s), set DOWN`);
          this.nodeDown(node, "Not responding");
        });
      }
    }

    /* ---------- logs ---------- */
    out(src, text, node) {
      this.log.push({ n: this.logTotal++, t: this.t, src, text, node: node || "" });
      if (this.log.length > LOG_CAP) this.log.splice(0, LOG_CAP / 6);
    }
    scaling(text, node) { this.out("scaling", text, node); }
    ctld(text, node) { this.out("slurmctld", `${ctldStamp(this.t)} ${text}`, node); }
    note(node, text) {
      if (!node) return;
      node.hist.push([this.t, text]);
      if (node.hist.length > 400) node.hist.splice(0, 100);
    }

    /* ---------- readouts ---------- */
    lightCounts() {
      const c = { off: 0, init: 0, idle: 0, run: 0, err: 0, term: 0 };
      for (const n of this.nodes) c[LIGHT_OF[n.state]]++;
      return c;
    }
    sample() {
      const c = this.lightCounts();
      this.series.t.push(this.t);
      for (const k of LIGHTS) this.series[k].push(c[k]);
      this.series.pend.push(this.pending.length);
    }
    lastHour() {
      const from = this.t - 3600;
      while (this.recentDone.length && this.recentDone[0] < from) this.recentDone.shift();
      while (this.recentStarts.length && this.recentStarts[0][0] < from) this.recentStarts.shift();
      let w = 0;
      for (const s of this.recentStarts) w += s[1];
      return { done: this.recentDone.length, starts: this.recentStarts.length, wait: this.recentStarts.length ? w / this.recentStarts.length : NaN };
    }
    liveFor(name) { return (this.byTag.get(name) || []).filter((i) => i.state !== "terminated"); }
    totalHours() {
      let s = this.closedHours;
      for (const i of this.live) if (i.runT >= 0) s += this.t - i.runT;
      return s;
    }
    status() {
      let configuring = 0, running = 0, pend = 0;
      for (const j of this.jobs.values()) { if (j.state === "PENDING") pend++; else if (j.state === "CONFIGURING") configuring++; else if (j.state === "RUNNING") running++; }
      const total = this.totalHours();
      let sum = 0;
      for (const k of HOURS) sum += this.hours[k];
      const perNode = new Map();
      let stranded = 0, double = 0, booting = 0, hung = 0, ec2Pending = 0, ec2Running = 0;
      for (const i of this.live) {
        perNode.set(i.name, (perNode.get(i.name) || 0) + 1);
        if (i.state === "pending") ec2Pending++; else ec2Running++;
        if (i.state === "running" && this.category(i) === "stranded") stranded++;
        if (i.hung) hung++; else if (i.step >= USER_DATA_FROM && !i.registered && i.regT < 0) booting++;
      }
      for (const v of perNode.values()) if (v > 1) double++;
      const downBy = (r) => this.nodes.some((n) => n.state === "DOWN" && n.reason === r);
      let names = 0, scripts = 0;
      for (const p of this.procs) if (p.kind === "resume" || p.kind === "suspend") { scripts++; names += p.names.length - p.i; }
      return {
        jobs: { pending: pend, configuring, running },
        hoursTotal: total, hoursSum: sum,
        hoursAddUp: Math.abs(total - sum) <= 1e-6 * Math.max(1, total),
        jobsAccounted: this.n.submitted === this.n.completed + this.jobs.size && pend === this.pending.length,
        faults: {
          resumeTimeout: downBy("ResumeTimeout"),
          notResponding: downBy("Not responding"),
          scriptFailed: this.nodes.some((n) => n.state === "POWERING_UP" && n.failedResume),
          stranded: stranded > 0,
          double: double > 0,
          reaperFailed: this.reaper.failed,
        },
        stranded, double, scripts, names, booting, hung, ec2Pending, ec2Running,
      };
    }
  }

  Object.assign(G, { Sim, ClientError, LIGHTS, LIGHT_OF, HOURS, T0, SLURMD_TIMEOUT, CLUSTER, stamp, iso });
  if (typeof module !== "undefined") module.exports = G;
})(typeof globalThis !== "undefined" ? globalThis : this);
