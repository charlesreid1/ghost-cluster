# Ghost Cluster (Slurm on AWS Simulator)

Ghost Cluster is a web app that simulates running a slurm cluster on AWS. 

Illustrates the various aspects of the five-part [Slurm on AWS series](https://charlesreid1.github.io/slurm-on-aws-part-1-faking-a-data-center.html) on charlesreid1.github.io: 
a Slurm controller with power saving, the four controller scripts of [Part 4](https://charlesreid1.github.io/slurm-on-aws-part-4-the-scaling-scripts.html), and an EC2 that is slow and sometimes fails. 

A viewer can watch delays and failures turn into idle queues, down nodes and wasted instance-hours.

The live page is at https://charlesreid1.github.io/ghost-cluster/, and the blog post [Ghost Cluster: A Slurm-on-AWS Simulator](https://charlesreid1.github.io/ghost-cluster-a-slurm-on-aws-simulator.html) walks through the five presets.

[![The Run and Node Lights panels at 12:30 on the calm day, with 27 of the 192 nodes running jobs and the rest powered down.](images/ghost-cluster-calm-day.png)](https://charlesreid1.github.io/ghost-cluster/#bay=cluster&preset=calm&seed=CALM-DAY-1104&speed=600)

The page has six bays, one per number key:

1. **Cluster:** the run. Preset, clock and seed, 192 node lights in the [Part 5](https://charlesreid1.github.io/slurm-on-aws-part-5-partitions-instance-types-and-node-pools.html) layout, fault counts, and one node's history.
2. **EC2:** boot time and boot hangs, API throttling, spot capacity failures and spot reclaims.
3. **Slurm:** ResumeTimeout against the boot times, SuspendTime and SuspendTimeout, and the reaper's schedule.
4. **Workload:** arrival rates, the burst button, the offered load on each partition, and the job shapes.
5. **Readouts:** throughput, node states over time, and instance-hours.
6. **Scripts and logs:** a mimic diagram of the controller scripts and the three logs.

Each setting in bays 02 to 04 shows a prediction computed from the settings alone beside the value measured in the run.

The Slurm bay on the slow boots preset, with boot times drawn against a 480-second ResumeTimeout and 19.2 percent of resumes ending DOWN:

![Boot times against a 480-second ResumeTimeout on the slow boots day, with 19.2 percent of resumes ending DOWN.](images/ghost-cluster-slow-boots.png)

The Readouts bay at the end of the calm day, with node states over time, throughput, and 481.2 instance-hours split by use:

![The Readouts bay at the end of the calm day: node states over time, throughput, and 481.2 instance-hours split by use.](images/ghost-cluster-calm-day-readouts.png)

The controller scripts mimic diagram at 07:05 on the job burst preset, with 58 node names waiting for slurm_scaling.py:

![The controller scripts mimic diagram at 07:05 on the job burst day, with 58 node names waiting for slurm_scaling.py.](images/ghost-cluster-job-burst-scripts.png)

## Opening the page

Open `index.html` in a browser, or serve the folder:

```
python3 -m http.server --bind 127.0.0.1 8000
```

and open http://127.0.0.1:8000/. Nothing needs installing or building, and the page makes no network request: the fonts are embedded in `fonts.css`.

- **`1` to `6`:** the bays. The five presets (calm day, spot capacity crunch, slow boots with a short ResumeTimeout, flaky user data, and a job burst after a quiet night) are buttons in bay 01.
- **`Space`:** pause or resume the clock.
- **`R`:** reset the run to 00:00 with the seed and the knobs as set. The job burst preset opens at 06:55, five minutes before the 07:00 burst.
- **`B`:** submit a burst of 120 batch jobs.
- **`M`, `S`:** reduced motion, scanlines.

The address holds the bay, the preset, the seed, the speed and every setting that differs from the preset, so a link such as `index.html#bay=slurm&preset=burst&seed=QUIET-NIGHT-0700&speed=600` reopens the same run.

## Tests

```
node test/test.js
```

The tests run in Node 14 or later with no packages, and check determinism (a preset and a seed give the same event log twice), the node state machine, the spot fallback and retries of slurm_scaling.py, and each reaper rule of Part 4.

## Files

- **`index.html`:** the page: nameplate, the six bays, and the notes beside each bay's panels.
- **`sim.js`:** the discrete-event simulation. slurmctld's node states and power saving, the scheduler, slurm_resume.sh, slurm_suspend.sh, slurm_scaling.py and slurm_reaper.py as processes that wait on simulated EC2 calls, and EC2 with boots, throttling, spot capacity failures and spot reclaims.
- **`cluster.js`:** the Part 5 node pools and partitions, the workload, the boot steps, the knobs and the five presets.
- **`predict.js`:** predictions from the settings alone: boot time spread, throttled calls, the share of resumes that end DOWN, spot interruptions, the reaper's wait, and the offered load.
- **`rng.js`:** named seeds, an FNV-1a hash of the name into a mulberry32 generator.
- **`app.js`:** the six bays around one simulation.
- **`style.css`, `fonts.css`, `LICENSE-FONTS.txt`:** the look of the control-panel-aesthetics style board, with Michroma, Chakra Petch and Share Tech Mono embedded under the SIL Open Font License 1.1.
- **`test/test.js`:** the Node tests.
- **`LICENSE`:** the MIT license for the code. The fonts keep their own license in `LICENSE-FONTS.txt`.

## Sources

- **The cluster, the scripts and their log lines:** Parts 1 to 5 of Slurm on AWS, read from the Pelican sources in the charlesreid1.github.io repository. The scaling and reaper log lines follow the print statements of the Part 4 scripts. The five posts:
  - [Part 1: Faking a Data Center](https://charlesreid1.github.io/slurm-on-aws-part-1-faking-a-data-center.html)
  - [Part 2: Storage](https://charlesreid1.github.io/slurm-on-aws-part-2-storage.html)
  - [Part 3: Controllers and Workers](https://charlesreid1.github.io/slurm-on-aws-part-3-controllers-and-workers.html)
  - [Part 4: The Scaling Scripts](https://charlesreid1.github.io/slurm-on-aws-part-4-the-scaling-scripts.html)
  - [Part 5: Partitions, Instance Types, and Node Pools](https://charlesreid1.github.io/slurm-on-aws-part-5-partitions-instance-types-and-node-pools.html)
- **The look:** `guide-retro-casette-futurism.md` and `index.html` of the control-panel-aesthetics repository.
- **Written for this page:** the slurmctld log lines, which use a Slurm-like format and are not copied from Slurm; the botocore error lines, written from memory of botocore's message format; and the backoff of a throttled call, a model of boto3's standard retry mode.
