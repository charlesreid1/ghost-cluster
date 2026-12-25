// The cluster from Part 5 of the Slurm on AWS series: three partitions, five node pools,
// one EC2 instance type per pool. Also the workload, the knobs and the five presets.
(function (root) {
  "use strict";
  const G = root.Ghost || (root.Ghost = {});

  // slurm.conf NodeName lines and the INSTANCE_TYPES table of slurm_scaling.py, Part 5
  const POOLS = [
    { prefix: "batch-small", count: 64, cpus: 4, mem: 15000, weight: 1, type: "m7i.xlarge", spot: true, part: "batch" },
    { prefix: "batch-medium", count: 64, cpus: 16, mem: 60000, weight: 10, type: "m7i.4xlarge", spot: true, part: "batch" },
    { prefix: "batch-large", count: 32, cpus: 32, mem: 120000, weight: 100, type: "m7i.8xlarge", spot: true, part: "batch" },
    { prefix: "highmem", count: 16, cpus: 32, mem: 250000, weight: 1, type: "r7i.8xlarge", spot: true, part: "highmem" },
    { prefix: "ondemand", count: 16, cpus: 16, mem: 60000, weight: 1, type: "m7i.4xlarge", spot: false, part: "ondemand" },
  ];
  const PARTITIONS = ["batch", "highmem", "ondemand"];

  const SLURM_CONF = [
    "NodeName=batch-small[001-064]  CPUs=4  RealMemory=15000  Weight=1   State=CLOUD",
    "NodeName=batch-medium[001-064] CPUs=16 RealMemory=60000  Weight=10  State=CLOUD",
    "NodeName=batch-large[001-032]  CPUs=32 RealMemory=120000 Weight=100 State=CLOUD",
    "NodeName=highmem[001-016]      CPUs=32 RealMemory=250000 State=CLOUD",
    "NodeName=ondemand[001-016]     CPUs=16 RealMemory=60000  State=CLOUD",
    "PartitionName=batch    Nodes=batch-small[001-064],batch-medium[001-064],batch-large[001-032] Default=YES State=UP",
    "PartitionName=highmem  Nodes=highmem[001-016]  State=UP",
    "PartitionName=ondemand Nodes=ondemand[001-016] State=UP",
  ];

  // Job shapes by partition: CPUs per node, node count, and mean run time in seconds.
  const WORKLOADS = {
    batch: { cpus: [[2, 0.55], [12, 0.3], [24, 0.15]], nodes: [[1, 0.7], [2, 0.15], [4, 0.1], [8, 0.05]], mean: 25 * 60, sigma: 0.9 },
    highmem: { cpus: [[32, 1]], nodes: [[1, 0.8], [2, 0.2]], mean: 70 * 60, sigma: 0.7 },
    ondemand: { cpus: [[16, 1]], nodes: [[1, 1]], mean: 3 * 3600, sigma: 0.6 },
    burst: { cpus: [[4, 1]], nodes: [[1, 1]], mean: 25 * 60, sigma: 0.4 },
  };
  const BURST_JOBS = 120;

  // A boot from run_instances to a registered slurmd: EC2 pending, the operating system,
  // then the worker user data steps of Part 3. share: the step's part of the mean boot time.
  const BOOT_STEPS = [
    { key: "pending", name: "EC2 pending", share: 0.25 },
    { key: "os", name: "operating system boot", share: 0.15 },
    { key: "tag", name: "Name tag and hostname", share: 0.05 },
    { key: "mount", name: "mount /shared and /scratch", share: 0.2 },
    { key: "users", name: "users and groups", share: 0.1 },
    { key: "munge", name: "MUNGE key and munge", share: 0.05 },
    { key: "conf", name: "slurm.conf", share: 0.05 },
    { key: "slurmd", name: "slurmd and scontrol update", share: 0.15 },
  ];
  const USER_DATA_FROM = 2;   // a hung boot stalls in one of the steps from here on

  const KNOBS = [
    { key: "bootMin", group: "ec2", name: "Boot time", unit: "min", min: 1, max: 15, step: 0.5, dp: 1,
      hint: "Mean time from run_instances to a registered slurmd." },
    { key: "hangPct", group: "ec2", name: "Boot hang rate", unit: "%", min: 0, max: 40, step: 0.5, dp: 1,
      hint: "Boots that stall in a user data step and never register." },
    { key: "apiPct", group: "ec2", name: "API throttle rate", unit: "%", min: 0, max: 80, step: 1, dp: 0,
      hint: "Chance that one EC2 API attempt is throttled. boto3 makes 5 attempts." },
    { key: "icePct", group: "ec2", name: "Spot capacity failures", unit: "%", min: 0, max: 100, step: 5, dp: 0,
      hint: "Spot run_instances calls that fail with InsufficientInstanceCapacity." },
    { key: "reclaimRate", group: "ec2", name: "Spot reclaim rate", unit: "per instance-hour", min: 0, max: 1, step: 0.01, dp: 2,
      hint: "AWS takes running spot instances back at this rate." },
    { key: "resumeTimeout", group: "slurm", name: "ResumeTimeout", unit: "s", min: 60, max: 1800, step: 30, dp: 0,
      hint: "Time a resumed node has to register before slurmctld sets the node DOWN." },
    { key: "suspendTime", group: "slurm", name: "SuspendTime", unit: "s", min: 30, max: 3600, step: 30, dp: 0,
      hint: "Idle time before slurmctld runs slurm_suspend.sh on a node." },
    { key: "suspendTimeout", group: "slurm", name: "SuspendTimeout", unit: "s", min: 10, max: 300, step: 10, dp: 0,
      hint: "Wait after slurm_suspend.sh before the node counts as powered down." },
    { key: "reaperMin", group: "slurm", name: "Reaper interval", unit: "min", choices: [5, 10, 20, 30, 60], dp: 0,
      hint: "The cron schedule of slurm_reaper.py, */20 in Part 4." },
    { key: "rateBatch", group: "work", name: "batch arrivals", unit: "jobs/h", min: 0, max: 120, step: 1, dp: 0,
      hint: "Jobs of 2, 12 or 24 CPUs per node on 1 to 8 nodes." },
    { key: "rateHighmem", group: "work", name: "highmem arrivals", unit: "jobs/h", min: 0, max: 30, step: 0.5, dp: 1,
      hint: "Whole-node jobs of 32 CPUs on 1 or 2 nodes." },
    { key: "rateOndemand", group: "work", name: "ondemand arrivals", unit: "jobs/h", min: 0, max: 20, step: 0.5, dp: 1,
      hint: "Long single-node jobs that cannot be interrupted." },
  ];

  const DEFAULTS = {
    bootMin: 5, hangPct: 1, apiPct: 2, icePct: 0, reclaimRate: 0.02,
    resumeTimeout: 900, suspendTime: 300, suspendTimeout: 60, reaperMin: 20,
    rateBatch: 20, rateHighmem: 2, rateOndemand: 1,
  };

  const PRESETS = [
    { key: "calm", name: "Calm day", seed: "CALM-DAY-1104", cfg: {} },
    { key: "crunch", name: "Spot capacity crunch", seed: "SPOT-CRUNCH-0412", cfg: { icePct: 70, reclaimRate: 0.4, rateBatch: 30 } },
    { key: "slowboot", name: "Slow boots, short ResumeTimeout", seed: "SLOW-BOOT-0900", cfg: { bootMin: 7, resumeTimeout: 480 } },
    { key: "flaky", name: "Flaky user data", seed: "FLAKY-BOOT-2187", cfg: { hangPct: 20 } },
    { key: "burst", name: "Job burst after a quiet night", seed: "QUIET-NIGHT-0700",
      cfg: { rateBatch: 1, rateHighmem: 0.2, rateOndemand: 0.1, apiPct: 50 }, actions: [{ at: 7 * 3600, burst: 160 }],
      startAt: 6 * 3600 + 55 * 60 },
  ];

  function presetCfg(key) {
    const p = PRESETS.find((x) => x.key === key) || PRESETS[0];
    return Object.assign({}, DEFAULTS, p.cfg);
  }

  Object.assign(G, { POOLS, PARTITIONS, SLURM_CONF, WORKLOADS, BURST_JOBS, BOOT_STEPS, USER_DATA_FROM, KNOBS, DEFAULTS, PRESETS, presetCfg });
  if (typeof module !== "undefined") module.exports = G;
})(typeof globalThis !== "undefined" ? globalThis : this);
