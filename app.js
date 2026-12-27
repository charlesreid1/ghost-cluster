// Ghost Cluster: six bays around one Sim (sim.js). The clock advances the simulation each frame,
// the settings in bays 02 to 04 write into the running simulation, and each frame redraws the open bay.
(function () {
  "use strict";
  const G = window.Ghost;
  const $ = (id) => document.getElementById(id);
  const fmt = (n) => Math.round(n).toLocaleString("en-US");
  const fx = (n, d) => n.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
  const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const pad = (n) => String(n).padStart(2, "0");
  const clock = (t) => G.stamp(t).slice(11);
  function setText(el, t) { if (el._t !== t) { el._t = t; el.textContent = t; } }
  function setClass(el, c) { if (el._c !== c) { el._c = c; el.setAttribute("class", c); } }
  function fit(c) {
    const b = c.getBoundingClientRect(), d = Math.min(window.devicePixelRatio || 1, 2);
    const w = Math.max(2, Math.round(b.width * d)), h = Math.max(2, Math.round(b.height * d));
    if (c.width !== w || c.height !== h) { c.width = w; c.height = h; }
    return { w, h, d };
  }
  // a slurm.conf name such as ResumeTimeout keeps its case inside a capital-letter label
  const tnHtml = (s) => esc(s).replace(/\b([A-Z][a-z]+[A-Z]\w*)/g, '<span class="tn">$1</span>');
  function dur(s) {
    if (!isFinite(s)) return "–";
    if (s < 90) return fx(s, 0) + " s";
    if (s < 5400) return fx(s / 60, 1) + " min";
    return fx(s / 3600, 1) + " h";
  }

  const SPEEDS = [[0, "❚❚", "Pause"], [1, "1×", "Real time"], [10, "10", "10 times"], [60, "60", "60 times"], [600, "600", "600 times"], [3600, "3600", "3600 times"]];
  const LIGHT_NAME = { off: "offline", init: "initializing", idle: "idle", run: "running", err: "error", term: "terminating" };
  const STACK = [["run", "#A8E4A0", "Running"], ["idle", "#6f6d63", "Idle"], ["init", "#56B4E9", "Initializing"], ["term", "#0072B2", "Terminating"], ["err", "#FF5240", "Error"]];
  const STEP_LABEL = ["pending", "OS boot", "Name tag", "mounts", "users", "MUNGE", "slurm.conf", "slurmd"];
  const LOGS = [["all", "All"], ["scaling", "Scaling"], ["reaper", "Reaper"], ["slurmctld", "slurmctld"], ["node", "Picked node"]];
  const LOG_SHOWN = 500;
  const BAYS = ["cluster", "ec2", "slurm", "work", "readouts", "scripts"];
  const PANEL_OF = { bootMin: "boot", hangPct: "boot", apiPct: "api", icePct: "spot", reclaimRate: "spot", resumeTimeout: "rt",
    suspendTime: "down", suspendTimeout: "down", reaperMin: "reaper", rateBatch: "work", rateHighmem: "work", rateOndemand: "work" };
  const P = G.predict;
  const pct = (x, d) => (isFinite(x) ? fx(100 * x, d === undefined ? 1 : d) + " %" : "–");

  const S = { bay: "cluster", preset: "calm", seed: "", speed: 60, lastSpeed: 60, overrides: {}, sel: -1, logFilter: "all",
    reduced: false, scan: true, fps: 60, countAt: 0, hash: "" };
  let sim = null;

  /* ---------------- address ---------------- */
  const KNOB = {};
  G.KNOBS.forEach((k) => { KNOB[k.key] = k; });
  function presetOf(key) { return G.PRESETS.find((p) => p.key === key) || G.PRESETS[0]; }
  function clampKnob(k, v) {
    if (!isFinite(v)) return null;
    if (k.choices) return k.choices.indexOf(v) >= 0 ? v : null;
    return Math.min(k.max, Math.max(k.min, Math.round(v / k.step) * k.step));
  }
  function readHash() {
    const q = new URLSearchParams((location.hash || "").slice(1));
    if (BAYS.indexOf(q.get("bay")) >= 0) S.bay = q.get("bay");
    S.preset = presetOf(q.get("preset")).key;
    S.seed = (q.get("seed") || presetOf(S.preset).seed).slice(0, 48);
    const sp = Number(q.get("speed"));
    if (SPEEDS.some((x) => x[0] === sp) && q.has("speed")) S.speed = sp;
    S.overrides = {};
    const base = G.presetCfg(S.preset);
    for (const k of G.KNOBS) {
      if (!q.has(k.key)) continue;
      const v = clampKnob(k, Number(q.get(k.key)));
      if (v !== null && v !== base[k.key]) S.overrides[k.key] = v;
    }
  }
  function writeHash() {
    const q = new URLSearchParams();
    q.set("bay", S.bay);
    q.set("preset", S.preset);
    q.set("seed", S.seed);
    q.set("speed", String(S.speed));
    for (const k of G.KNOBS) if (k.key in S.overrides) q.set(k.key, String(S.overrides[k.key]));
    S.hash = "#" + q.toString();
    if (location.hash !== S.hash) history.replaceState(null, "", S.hash);
  }

  /* ---------------- run ---------------- */
  function reset() {
    sim = new G.Sim({ preset: S.preset, seed: S.seed, cfg: S.overrides });
    // a preset whose event comes late opens just before the event, with the hours before it already run
    if (presetOf(S.preset).startAt) sim.runUntil(presetOf(S.preset).startAt);
    DIRTY.all = true; S.countAt = 0;
    syncControls();
    rebuildLog();
    renderHistory(true);
    writeHash();
  }
  function choosePreset(key) {
    S.preset = presetOf(key).key; S.seed = presetOf(key).seed; S.overrides = {};
    reset();
  }
  function setKnob(key, v) {
    const base = G.presetCfg(S.preset)[key];
    if (v === base) delete S.overrides[key]; else S.overrides[key] = v;
    sim.setCfg(key, v);
    showKnob(key);
    if (key === "bootMin") showTicks();
    DIRTY.all = true;
    writeHash();
  }
  function setSpeed(v) {
    S.speed = v;
    if (v > 0) S.lastSpeed = v;
    [...$("speedSeg").children].forEach((b) => b.setAttribute("aria-pressed", String(Number(b.dataset.v) === v)));
    S.countAt = 0;
    writeHash();
  }

  /* ---------------- control panel ---------------- */
  function buildControls() {
    $("presets").innerHTML = G.PRESETS.map((p, i) =>
      `<button class="key" data-p="${p.key}" aria-pressed="false"><i class="lamp"></i><span class="kn">${i + 1}</span><span class="kl">${tnHtml(p.name)}</span></button>`).join("");
    $("presets").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) choosePreset(b.dataset.p); });
    $("speedSeg").innerHTML = SPEEDS.map((s) => `<button data-v="${s[0]}" aria-label="${s[2]}" aria-pressed="false">${s[1]}</button>`).join("");
    $("speedSeg").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) setSpeed(Number(b.dataset.v)); });
    for (const panel of ["boot", "api", "spot", "rt", "down", "reaper", "work"]) {
      $("form-" + panel).innerHTML = G.KNOBS.filter((k) => PANEL_OF[k.key] === panel).map((k) => {
        const id = "k-" + k.key;
        const name = `<label class="klab${/^[A-Z][a-z]+[A-Z]/.test(k.name) ? " tn" : ""}" for="${id}">${esc(k.name)}</label>`;
        if (k.choices) {
          return name + `<div><div class="seg" id="${id}" role="group" aria-label="${esc(k.name)}">` +
            k.choices.map((c) => `<button data-v="${c}" aria-pressed="false">${c}</button>`).join("") +
            `</div><div class="hint">${esc(k.unit)} · ${esc(k.hint)}</div></div>`;
        }
        const extra = k.key === "resumeTimeout" ? `<div class="theory" id="rtTicks">–</div>` : "";
        return name + `<div><div class="slide"><div class="track"><input type="range" id="${id}" min="${k.min}" max="${k.max}" step="${k.step}"><div id="tk-${k.key}"></div></div>` +
          `<output class="val" id="v-${k.key}" for="${id}">–</output></div>` +
          `<div class="ends"><span>${k.min}</span><span>${k.max}</span></div>${extra}<div class="hint">${esc(k.hint)}</div></div>`;
      }).join("");
    }
    for (const k of G.KNOBS) {
      const el = $("k-" + k.key);
      if (k.choices) el.addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) setKnob(k.key, Number(b.dataset.v)); });
      else el.addEventListener("input", () => setKnob(k.key, clampKnob(k, Number(el.value))));
    }
    $("seedIn").addEventListener("change", () => { S.seed = ($("seedIn").value.trim() || presetOf(S.preset).seed).slice(0, 48); reset(); });
    $("resetBtn").addEventListener("click", reset);
    $("burstBtn").addEventListener("click", () => sim.burst(G.BURST_JOBS));
  }
  function knobText(k, v) { return fx(v, k.dp) + (k.unit === "%" ? " %" : k.unit === "s" ? " s" : k.unit === "min" ? " min" : k.unit === "jobs/h" ? " /h" : ""); }
  function showKnob(key) {
    const k = KNOB[key], v = sim.cfg[key], el = $("k-" + key);
    if (k.choices) { [...el.children].forEach((b) => b.setAttribute("aria-pressed", String(Number(b.dataset.v) === v))); return; }
    if (Number(el.value) !== v) el.value = String(v);
    el.setAttribute("aria-valuetext", knobText(k, v) + (k.unit === "per instance-hour" ? " per instance-hour" : ""));
    setText($("v-" + key), knobText(k, v));
  }
  function showTicks() {
    const k = KNOB.resumeTimeout, p = P.boot(sim.cfg.bootMin);
    const pos = (v) => `calc(6px + ${Math.min(1, Math.max(0, (v - k.min) / (k.max - k.min)))} * (100% - 12px))`;
    $("tk-resumeTimeout").innerHTML = [p.mean, p.p99].map((v) => `<i class="tk" style="left:${pos(v)}"></i>`).join("");
    $("rtTicks").innerHTML = `Cyan ticks: predicted boot, mean <span class="th">${fmt(p.mean)} s</span>, 99th percentile <span class="th">${fmt(p.p99)} s</span>`;
  }
  function syncControls() {
    [...$("presets").children].forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.p === S.preset)));
    setText($("presetNo"), String(G.PRESETS.findIndex((p) => p.key === S.preset) + 1));
    const pr = presetOf(S.preset);
    $("presetH").innerHTML = tnHtml(pr.name);
    [...$("presetNotes").children].forEach((el) => el.classList.toggle("on", el.dataset.p === S.preset));
    $("seedIn").value = S.seed;
    setText($("cSeed"), S.seed);
    for (const k of G.KNOBS) showKnob(k.key);
    showTicks();
    setSpeed(S.speed);
  }

  /* ---------------- node lights ---------------- */
  let LIGHT_EL = [];
  function buildLights() {
    let html = "", i = 0;
    for (const part of G.PARTITIONS) {
      const pools = G.POOLS.filter((p) => p.part === part), n = pools.reduce((s, p) => s + p.count, 0);
      html += `<div><div class="part-h"><span>${part}</span><span class="sub">${n} nodes${part === "batch" ? " · Default=YES" : ""}</span></div>`;
      for (const p of pools) {
        html += `<div class="pool"><div class="pool-l"><b>${p.prefix}[001-${String(p.count).padStart(3, "0")}]</b>${p.type} · ${p.spot ? "spot" : "on-demand"}<br>${p.cpus} CPUs · Weight=${p.weight}</div><div class="lights">`;
        for (let k = 0; k < p.count; k++, i++) html += `<button class="lt off" data-i="${i}" tabindex="${i === 0 ? 0 : -1}"></button>`;
        html += `</div></div>`;
      }
      html += `</div>`;
    }
    $("parts").innerHTML = html;
    LIGHT_EL = [...$("parts").querySelectorAll(".lt")];
    $("parts").addEventListener("click", (e) => { const b = e.target.closest(".lt"); if (b) pick(Number(b.dataset.i)); });
    $("parts").addEventListener("keydown", (e) => {
      const b = e.target.closest(".lt");
      if (!b) return;
      const step = { ArrowLeft: -1, ArrowRight: 1, ArrowUp: -32, ArrowDown: 32 }[e.key];
      if (step === undefined) return;
      e.preventDefault();
      const j = Math.min(LIGHT_EL.length - 1, Math.max(0, Number(b.dataset.i) + step));
      pick(j); LIGHT_EL[j].focus();
    });
  }
  function pick(i) {
    if (S.sel >= 0) LIGHT_EL[S.sel].tabIndex = -1;
    S.sel = i; LIGHT_EL[i].tabIndex = 0;
    renderHistory(true);
    if (S.logFilter === "node") rebuildLog(); else markPicked();
  }
  function renderLights(live) {
    for (let i = 0; i < sim.nodes.length; i++) {
      const n = sim.nodes[i], l = G.LIGHT_OF[n.state];
      const orphan = l === "off" && live.has(n.name);
      const c = "lt " + l + (orphan ? " orphan" : "") + (i === S.sel ? " sel" : "");
      const el = LIGHT_EL[i];
      if (el._c !== c) { el._c = c; el.className = c; el.setAttribute("aria-label", `${n.name}: ${LIGHT_NAME[l]}${orphan ? ", an instance still running" : ""}`); }
    }
  }

  /* ---------------- node history ---------------- */
  let histN = -1;
  function renderHistory(force) {
    const box = $("hSteps");
    if (S.sel < 0 || !sim) {
      if (force) {
        box.innerHTML = STEP_LABEL.map((s) => `<span><i></i>${s}</span>`).join("");
        $("hInsts").innerHTML = "<tr><td>–</td><td>–</td><td class=num>–</td><td class=num>–</td><td>–</td></tr>".repeat(4);
        $("hLog").innerHTML = "";
      }
      return;
    }
    const n = sim.nodes[S.sel];
    setText($("hName"), n.name);
    setText($("hState"), n.state + (n.state === "DOWN" ? " · " + n.reason : ""));
    setText($("hPool"), `${n.pool.type} · ${n.pool.spot ? "spot" : "on-demand"}`);
    setText($("hJobs"), `${n.jobs.length} · ${n.free} of ${n.pool.cpus}`);
    const insts = sim.byTag.get(n.name) || [], last = insts[insts.length - 1];
    box.innerHTML = STEP_LABEL.map((s, i) => {
      let c = "";
      if (last) {
        if (i < last.step) c = "done";
        else if (i === last.step && last.hung) c = "hung";
        else if (i === last.step && last.state !== "terminated" && last.regT < 0) c = "now";
      }
      return `<span class="${c}"><i></i>${s}</span>`;
    }).join("");
    const rows = insts.slice(-4).reverse().map((i) => {
      const market = i.fallback ? "on-demand fallback" : i.market;
      const end = (i.hung ? "stalled" + (i.state === "terminated" ? ", " : "") : "") +
        (i.state === "terminated" ? i.endBy : i.hung ? "" : i.regT >= 0 ? (i.registered ? "registered" : "ignored") : i.state);
      return `<tr><td class="no">${i.id}</td><td>${market}</td><td class="num">${clock(i.launchT)}</td><td class="num">${i.endT >= 0 ? clock(i.endT) : "–"}</td><td class="st${i.hung || end === "ignored" ? " rd" : ""}">${end}</td></tr>`;
    });
    while (rows.length < 4) rows.push("<tr><td>–</td><td>–</td><td class=num>–</td><td class=num>–</td><td>–</td></tr>");
    const tb = rows.join("");
    if ($("hInsts")._h !== tb) { $("hInsts")._h = tb; $("hInsts").innerHTML = tb; }
    const hl = $("hLog");
    if (force || histN !== n.hist.length || hl._node !== n.name) {
      const atEnd = hl.scrollHeight - hl.scrollTop - hl.clientHeight < 30;
      hl.innerHTML = n.hist.slice(-60).map((h) => `<div><span class="t">${clock(h[0])}</span><span>${esc(h[1])}</span></div>`).join("");
      if (atEnd || force || hl._node !== n.name) hl.scrollTop = hl.scrollHeight;
      histN = n.hist.length; hl._node = n.name;
    }
  }

  /* ---------------- logs ---------------- */
  let logCursor = 0;
  const BAD = /FAILED|ClientError|error:|Requeuing/;
  function lineMatch(l) {
    if (S.logFilter === "all") return true;
    if (S.logFilter === "node") return S.sel >= 0 && l.node === sim.nodes[S.sel].name;
    return l.src === S.logFilter;
  }
  function lineHtml(l) {
    const pickName = S.sel >= 0 ? sim.nodes[S.sel].name : "";
    const c = "ln" + (BAD.test(l.text) ? " bad" : "") + (pickName && l.node === pickName ? " pick" : "");
    return `<div class="${c}" data-node="${esc(l.node)}"><span class="t">${clock(l.t)}</span><span class="s">${l.src === "slurmctld" ? "ctld" : l.src}</span><span class="x">${esc(l.text)}</span></div>`;
  }
  function rebuildLog() {
    const w = $("logw"), out = [];
    for (let i = sim.log.length - 1; i >= 0 && out.length < LOG_SHOWN; i--) if (lineMatch(sim.log[i])) out.push(sim.log[i]);
    w.innerHTML = out.reverse().map(lineHtml).join("");
    w.scrollTop = w.scrollHeight;
    logCursor = sim.logTotal;
    [...$("logSeg").children].forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.f === S.logFilter)));
  }
  function appendLog() {
    if (sim.logTotal === logCursor) return;
    const w = $("logw"), atEnd = w.scrollHeight - w.scrollTop - w.clientHeight < 40;
    const first = sim.log.length - (sim.logTotal - logCursor);
    let html = "";
    for (let i = Math.max(0, first); i < sim.log.length; i++) if (lineMatch(sim.log[i])) html += lineHtml(sim.log[i]);
    logCursor = sim.logTotal;
    if (!html) return;
    w.insertAdjacentHTML("beforeend", html);
    while (w.childElementCount > LOG_SHOWN) w.firstElementChild.remove();
    if (atEnd) w.scrollTop = w.scrollHeight;
  }
  function markPicked() {
    const name = S.sel >= 0 ? sim.nodes[S.sel].name : "";
    for (const el of $("logw").children) el.classList.toggle("pick", !!name && el.dataset.node === name);
  }

  /* ---------------- mimic diagram ---------------- */
  // viewBox 740 wide, so the diagram draws near 1:1 in the left column and its text keeps the sizes of the style board
  const BOXES = [
    ["bQ", 10, 16, 190, "JOB QUEUE"], ["bC", 275, 16, 190, "SLURMCTLD"], ["bS", 540, 16, 190, "RESUME AND SUSPEND"],
    ["bU", 10, 214, 190, "WORKER USER DATA"], ["bE", 275, 214, 190, "EC2"], ["bP", 540, 214, 190, "SLURM_SCALING.PY"],
    ["bR", 330, 115, 140, "SLURM_REAPER.PY"],
  ];
  const PIPES = [
    ["pQ", "M200 51 H275", "jobs", 237, 42, "middle"], ["pH", "M465 51 H540", "hostlist", 502, 42, "middle"],
    ["pN", "M635 86 V214", "name, up or down", 625, 154, "end"], ["pA", "M540 249 H465", "API calls", 502, 240, "middle"],
    ["pB", "M275 249 H200", "boot", 237, 240, "middle"], ["pRg", "M105 214 V150 H300 V86", "scontrol update NodeAddr", 115, 142, "start"],
    ["pF", "M400 115 V86", "POWER_DOWN_FORCE", 410, 104, "start"], ["pD", "M400 185 V214", "describe, terminate", 410, 203, "start"],
  ];
  function buildMimic() {
    let s = `<svg viewBox="0 0 740 296" role="img" aria-label="Mimic diagram of the controller scripts">`;
    for (const p of PIPES) s += `<path class="pipe" d="${p[1]}"/><path class="flow" id="${p[0]}" d="${p[1]}"/>`;
    for (const p of PIPES) s += `<text class="pl" x="${p[3]}" y="${p[4]}" text-anchor="${p[5]}">${p[2]}</text>`;
    for (const b of BOXES) {
      s += `<rect class="box" x="${b[1]}" y="${b[2]}" width="${b[3]}" height="70" rx="3"/>` +
        `<text class="t1" x="${b[1] + 10}" y="${b[2] + 19}">${b[4]}</text>` +
        `<text class="t2" id="${b[0]}v" x="${b[1] + 10}" y="${b[2] + 42}">–</text>` +
        `<text class="t3" id="${b[0]}s" x="${b[1] + 10}" y="${b[2] + 60}">–</text>`;
    }
    $("mimic").innerHTML = s + "</svg>";
  }
  function renderMimic(st) {
    const c = sim.lightCounts(), set = (id, t) => setText($(id), t), pl = (n, w) => `${fmt(n)} ${w}${n === 1 ? "" : "s"}`;
    set("bQv", `${fmt(st.jobs.pending + st.jobs.configuring)} waiting`);
    set("bQs", `${fmt(st.jobs.running)} running · ${fmt(sim.n.submitted)} submitted`);
    set("bCv", `${c.init} resuming`);
    set("bCs", `${c.term} suspending · ${c.err} DOWN`);
    set("bSv", `${pl(st.names, "name")} waiting`);
    set("bSs", `${pl(st.scripts, "script")} · ${fmt(sim.n.scriptFailures)} FAILED`);
    set("bPv", `${pl(sim.apiInFlight, "call")} in flight`);
    set("bPs", `${fmt(sim.n.throttles)} throttled · ${pl(sim.n.fallbacks, "fallback")}`);
    set("bEv", `${st.ec2Running} running`);
    set("bEs", `${st.ec2Pending} pending · ${pl(sim.n.reclaims, "reclaim")}`);
    set("bUv", `${st.booting} booting`);
    set("bUs", `${st.hung} stalled · ${fmt(sim.n.hung)} since 00:00`);
    set("bRv", sim.reaper.running ? "running" : `next ${clock(sim.reaper.next).slice(0, 5)}`);
    set("bRs", `cron */${sim.cfg.reaperMin} · ${pl(sim.n.reaperFixes, "fix")}`.replace("fixs", "fixes"));
    const on = { pQ: st.jobs.pending > 0, pH: st.names > 0, pN: st.scripts > 0, pA: sim.apiInFlight > 0, pB: st.ec2Pending + st.booting > 0,
      pRg: c.init > 0, pF: sim.reaper.running, pD: sim.reaper.running };
    for (const id in on) setClass($(id), "flow" + (on[id] ? " on" : ""));
  }

  /* ---------------- fault counts ---------------- */
  function renderFaults(st) {
    let down = 0;
    for (const n of sim.nodes) if (n.state === "DOWN") down++;
    setText($("fcDown"), fmt(down)); setText($("fcStr"), fmt(st.stranded)); setText($("fcDbl"), fmt(st.double));
    setText($("fcRp"), sim.reaper.runs ? (sim.reaper.failed ? "failed" : "ok") : "none yet");
    setText($("fcRto"), fmt(sim.n.resumeTimeouts)); setText($("fcNr"), fmt(sim.n.notResponding));
    setText($("fcSf"), fmt(sim.n.scriptFailures)); setText($("fcRq"), fmt(sim.n.requeues));
  }

  /* ---------------- readouts ---------------- */
  function renderReadouts(st) {
    const lh = sim.lastHour(), c = sim.cfg;
    const pred = c.rateBatch + c.rateHighmem + c.rateOndemand;
    setText($("thVal"), fmt(lh.done));
    setText($("thPred"), fx(pred, 1));
    const tol = 2 * Math.sqrt(pred) + 1;
    let pill = "pill", txt = "FIRST HOUR";
    if (sim.t >= 3600) {
      if (lh.done < pred - tol) { pill = "pill rd"; txt = "FALLING BEHIND"; }
      else if (lh.done > pred + tol) txt = "CATCHING UP";
      else { pill = "pill gr"; txt = "KEEPING UP"; }
    }
    setClass($("thPill"), pill); setText($("thPill"), txt);
    setText($("thWait"), fmt(st.jobs.pending + st.jobs.configuring));
    setText($("thAvg"), dur(lh.wait));
    setText($("thRun"), fmt(st.jobs.running));
    setText($("thReq"), fmt(sim.n.requeues));
    setText($("thDone"), fmt(sim.n.completed));
    setText($("thSub"), fmt(sim.n.submitted));
    const H = sim.hours, tot = st.hoursTotal, pct = (x) => (tot > 0 ? (100 * x) / tot : 0);
    setText($("hrVal"), fx(tot / 3600, 1));
    const cell = (id, x) => setText($(id), `${fx(x / 3600, 1)} h · ${fx(pct(x), 0)} %`);
    cell("hrJobs", H.jobs); cell("hrBoot", H.boot); cell("hrIdle", H.idle); cell("hrStr", H.stranded); cell("hrFb", sim.fallbackHours);
    setText($("hrRec"), fmt(sim.n.reclaims));
    [["hbJobs", H.jobs], ["hbBoot", H.boot], ["hbIdle", H.idle], ["hbStr", H.stranded]].forEach(([id, x]) => { $(id).style.width = pct(x) + "%"; });
  }

  /* ---------------- chart: node states over time ---------------- */
  const ENDS = [[3600, 900], [7200, 1800], [10800, 1800], [14400, 3600], [21600, 3600], [28800, 7200], [43200, 7200], [64800, 10800],
    [86400, 14400], [129600, 21600], [172800, 28800], [259200, 43200], [345600, 43200], [432000, 86400], [604800, 86400]];
  function axisEnd(t) {
    for (const e of ENDS) if (t <= e[0]) return e;
    const w = Math.ceil(t / 604800);
    return [w * 604800, w * 86400];
  }
  function tickLabel(v, step) {
    if (step < 3600) return fmt(v / 60) + " min";
    if (step < 86400 || v % 86400) return fmt(v / 3600) + " h";
    return fmt(v / 86400) + " d";
  }
  const CH = { hover: -1, lastN: -1, lastW: 0, dirty: true };
  function drawChart() {
    const cv = $("chart"), { w, h, d } = fit(cv), g = cv.getContext("2d"), se = sim.series;
    g.clearRect(0, 0, w, h);
    const L = 40 * d, R = w - 14 * d, T = 12 * d, B = h - 28 * d, N = sim.nodes.length;
    const [end, step] = axisEnd(Math.max(sim.t, 1));
    const X = (t) => L + (R - L) * (t / end), Y = (v) => B - (B - T) * (v / N);
    g.font = `${11.5 * d}px "Share Tech Mono", ui-monospace, monospace`;
    g.fillStyle = "#DDD7C3"; g.textBaseline = "middle"; g.textAlign = "right";
    for (const v of [0, 48, 96, 144, 192]) {
      g.strokeStyle = "rgba(221,215,195,.2)"; g.lineWidth = 1;
      g.beginPath(); g.moveTo(L, Math.round(Y(v)) + 0.5); g.lineTo(R, Math.round(Y(v)) + 0.5); g.stroke();
      g.fillText(String(v), L - 6 * d, Y(v));
    }
    g.textAlign = "center"; g.textBaseline = "top";
    for (let v = 0; v <= end + 1e-6; v += step) {
      const x = Math.round(X(v)) + 0.5;
      g.strokeStyle = "rgba(221,215,195,.07)"; g.beginPath(); g.moveTo(x, T); g.lineTo(x, B); g.stroke();
      g.textAlign = v === 0 ? "left" : v >= end - 1e-6 ? "right" : "center";
      g.fillText(v === 0 ? "t = 0" : tickLabel(v, step), x, B + 7 * d);
    }
    // stacked bands, sampled once per pixel column
    const n = se.t.length, cols = Math.max(2, Math.floor((X(sim.t) - L) / d)), idx = [];
    for (let k = 0; k <= cols; k++) {
      const t = (sim.t * k) / cols;
      let lo = 0, hi = n - 1;
      while (lo < hi) { const m = (lo + hi + 1) >> 1; if (se.t[m] <= t) lo = m; else hi = m - 1; }
      idx.push(lo);
    }
    const now = sim.lightCounts(), at = (key, k) => (k === cols ? now[key] : se[key][idx[k]]);
    const base = new Array(cols + 1).fill(0);
    for (const [key, color] of STACK) {
      g.fillStyle = color; g.beginPath();
      for (let k = 0; k <= cols; k++) { const x = L + k * d; if (k) g.lineTo(x, Y(base[k] + at(key, k))); else g.moveTo(x, Y(base[k] + at(key, k))); }
      for (let k = cols; k >= 0; k--) g.lineTo(L + k * d, Y(base[k]));
      g.closePath(); g.fill();
      for (let k = 0; k <= cols; k++) base[k] += at(key, k);
    }
    g.strokeStyle = "rgba(221,215,195,.45)"; g.lineWidth = 1;
    g.beginPath(); g.moveTo(L + 0.5, T); g.lineTo(L + 0.5, B + 0.5); g.lineTo(R, B + 0.5); g.stroke();
    CH.geom = { L, R, end, d, cols };
    if (CH.hover >= 0) {
      const x = CH.hover * d;
      if (x >= L && x <= X(sim.t)) { g.strokeStyle = "rgba(221,215,195,.6)"; g.beginPath(); g.moveTo(Math.round(x) + 0.5, T); g.lineTo(Math.round(x) + 0.5, B); g.stroke(); }
    }
    CH.dirty = false;
  }
  function hoverChart(e) {
    const cv = $("chart"), r = cv.getBoundingClientRect(), tip = $("ctip");
    CH.hover = e.clientX - r.left; CH.dirty = true;
    const gm = CH.geom;
    if (!gm) return;
    const t = ((CH.hover * gm.d - gm.L) / (gm.R - gm.L)) * gm.end;
    if (t < 0 || t > sim.t) { tip.hidden = true; return; }
    const se = sim.series;
    let lo = 0, hi = se.t.length - 1;
    while (lo < hi) { const m = (lo + hi + 1) >> 1; if (se.t[m] <= t) lo = m; else hi = m - 1; }
    const off = se.off[lo];
    tip.innerHTML = `${clock(se.t[lo])}<br>` + STACK.map(([k, col, name]) => `<i style="background:${col}"></i>${name} ${se[k][lo]}`).join("<br>") +
      `<br><i style="background:#0b0e0d;box-shadow:inset 0 0 0 1px #8E9489"></i>Offline ${off}`;
    tip.hidden = false;
    const x = CH.hover + 14, flip = x + 170 > r.width;
    tip.style.left = (flip ? CH.hover - 180 : x) + "px"; tip.style.top = Math.max(4, e.clientY - r.top - 60) + "px";
  }

  /* ---------------- counters ---------------- */
  function renderCounters() {
    setText($("cClock"), G.stamp(sim.t).slice(0, 16));
    const s = Math.floor(sim.t);
    setText($("cElapsed"), `${Math.floor(s / 86400)} d ${pad(Math.floor((s % 86400) / 3600))}:${pad(Math.floor((s % 3600) / 60))}`);
    setText($("cSpeed"), S.speed ? `${fmt(S.speed)}×` : "paused");
    setText($("cEvents"), fmt(sim.events));
    setText($("cFps"), `${fmt(S.fps)} fps`);
    setClass($("masterLed"), S.speed ? "led ok" : "led off");
    const changed = G.KNOBS.filter((k) => k.key in S.overrides).map((k) => k.name), p = presetOf(S.preset).name;
    setText($("setNote"), changed.length ? `Settings: ${changed.length} changed from the ${p} preset (${changed.join(", ")}).` : `Settings: as the ${p} preset sets them.`);
  }

  /* ---------------- bays ---------------- */
  const DIRTY = { all: true };
  function selectBay(b) {
    S.bay = b;
    for (const x of BAYS) {
      $("bay-" + x).hidden = x !== b;
      $("tab-" + x).setAttribute("aria-selected", String(x === b));
    }
    setText($("sheetNo"), pad(BAYS.indexOf(b) + 1));
    if (b === "scripts") rebuildLog();
    if (b === "cluster") renderHistory(true);
    DIRTY.all = true; CH.dirty = true;
    writeHash();
  }

  /* ---------------- small charts ---------------- */
  // A chart frame: gridlines at the labeled values, axis labels in white, the two axes.
  function chartFrame(cv, xt, yt, xMax, yMax) {
    const { w, h, d } = fit(cv), g = cv.getContext("2d");
    g.clearRect(0, 0, w, h);
    const L = 44 * d, R = w - 16 * d, T = 12 * d, B = h - 28 * d;
    const X = (v) => L + (R - L) * (v / xMax), Y = (v) => B - (B - T) * (v / yMax);
    g.font = `${11.5 * d}px "Share Tech Mono", ui-monospace, monospace`;
    g.fillStyle = "#DDD7C3"; g.lineWidth = 1;
    g.textAlign = "right"; g.textBaseline = "middle";
    for (const [v, lab] of yt) {
      g.strokeStyle = "rgba(221,215,195,.2)"; g.beginPath(); g.moveTo(L, Math.round(Y(v)) + 0.5); g.lineTo(R, Math.round(Y(v)) + 0.5); g.stroke();
      g.fillText(lab, L - 6 * d, Y(v));
    }
    g.textBaseline = "top";
    xt.forEach(([v, lab], k) => {
      const x = Math.round(X(v)) + 0.5;
      g.strokeStyle = "rgba(221,215,195,.07)"; g.beginPath(); g.moveTo(x, T); g.lineTo(x, B); g.stroke();
      g.textAlign = k === 0 ? "left" : k === xt.length - 1 ? "right" : "center";
      g.fillText(lab, x, B + 7 * d);
    });
    g.strokeStyle = "rgba(221,215,195,.45)";
    g.beginPath(); g.moveTo(L + 0.5, T); g.lineTo(L + 0.5, B + 0.5); g.lineTo(R, B + 0.5); g.stroke();
    return { g, d, X, Y, L, R, T, B };
  }
  function dot(g, x, y, d, color) {
    g.fillStyle = "#040605"; g.beginPath(); g.arc(x, y, 6 * d, 0, 7); g.fill();
    g.fillStyle = color; g.beginPath(); g.arc(x, y, 4 * d, 0, 7); g.fill();
  }
  function niceStep(span, n) {
    const raw = span / n, m = Math.pow(10, Math.floor(Math.log10(raw)));
    for (const f of [1, 2, 2.5, 5, 10]) if (f * m >= raw) return f * m;
    return 10 * m;
  }

  /* ---------------- bay 02: EC2 ---------------- */
  function buildBootSteps() {
    const b = P.boot(sim.cfg.bootMin);
    $("btSteps").innerHTML = b.steps.map((st, i) =>
      `<tr><td>${esc(st.name)}${i >= G.USER_DATA_FROM ? ' <span class="dim">· user data</span>' : ""}</td><td class="num">${fmt(st.mean)} s</td>` +
      `<td><i class="sbar" style="width:${(100 * G.BOOT_STEPS[i].share / 0.25).toFixed(1)}%"></i></td></tr>`).join("");
  }
  function agree(m, p, tol, n, few) {
    if (!(n >= few) || !isFinite(m)) return ["pill", "TOO FEW"];
    return Math.abs(m - p) <= tol ? ["pill gr", "AGREES"] : ["pill rd", "DISAGREES"];
  }
  function renderEc2() {
    const c = sim.cfg, n = sim.n, b = P.boot(c.bootMin);
    if (DIRTY.all) buildBootSteps();
    const m = n.boots ? n.bootSum / n.boots : NaN;
    setText($("btVal"), isFinite(m) ? fmt(m) : "–");
    const [pc, pt] = agree(m, b.mean, (3 * b.sd) / Math.sqrt(n.boots || 1) + 2, n.boots, 5);
    setClass($("btPill"), pc); setText($("btPill"), pt);
    setText($("btMean"), fmt(b.mean) + " s"); setText($("btP99"), fmt(b.p99) + " s");
    setText($("btN"), fmt(n.boots));
    setText($("btHung"), n.launches ? `${fmt(n.hung)} · ${pct(n.hung / n.launches)}` : "–");
    setText($("btHungP"), pct(c.hangPct / 100));
    const p = c.apiPct / 100, call = P.apiCall(p), node = P.resumeNode(p);
    setText($("apFail"), pct(call.fail, 2));
    setText($("apNode"), pct(node.fail, 2));
    setText($("apSec"), fx(node.seconds, 2) + " s");
    setText($("apSecM"), n.resumeNodes ? fx(n.resumeNodeSum / n.resumeNodes, 2) + " s" : "–");
    setText($("ap88"), fx((88 * node.seconds) / 60, 1) + " min");
    setText($("apThr"), n.attempts ? pct(n.throttles / n.attempts) : "–");
    const sp = P.spot(c);
    setText($("spFb"), pct(sp.fallback, 0));
    setText($("spFbM"), n.spotTries ? pct(n.fallbacks / n.spotTries) : "–");
    setText($("spLife"), isFinite(sp.lifetime) ? fx(sp.lifetime, 1) + " h" : "no reclaims");
    setText($("spRec"), fmt(n.reclaims));
    setText($("spBatch"), pct(sp.batch)); setText($("spHigh"), pct(sp.highmem));
    drawApi();
  }
  function drawApi() {
    const c = sim.cfg, n = sim.n;
    const xt = [0, 20, 40, 60, 80].map((v) => [v, v === 0 ? "p = 0 %" : v + " %"]);
    const yt = [0, 5, 10, 15, 20].map((v) => [v, v === 20 ? "20 s" : String(v)]);
    const f = chartFrame($("apiChart"), xt, yt, 80, 20), g = f.g, d = f.d;
    g.strokeStyle = "#74DBCF"; g.lineWidth = 2.2 * d; g.beginPath();
    for (let v = 0; v <= 80; v += 0.5) { const y = f.Y(Math.min(20, P.resumeNode(v / 100).seconds)); if (v) g.lineTo(f.X(v), y); else g.moveTo(f.X(v), y); }
    g.stroke();
    const x = f.X(c.apiPct);
    g.strokeStyle = "rgba(255,179,71,.75)"; g.lineWidth = 1.5 * d; g.beginPath(); g.moveTo(x, f.T); g.lineTo(x, f.B); g.stroke();
    dot(g, x, f.Y(Math.min(20, P.resumeNode(c.apiPct / 100).seconds)), d, "#FFB347");
    if (n.resumeNodes >= 5) dot(g, x, f.Y(Math.min(20, n.resumeNodeSum / n.resumeNodes)), d, "#DDD7C3");
  }

  /* ---------------- bay 03: Slurm ---------------- */
  function renderSlurm() {
    const c = sim.cfg, n = sim.n, miss = P.resumeMiss(c);
    const m = n.resumes ? n.resumeTimeouts / n.resumes : NaN;
    setText($("rtVal"), isFinite(m) ? fx(100 * m, 1) : "–");
    const [pc, pt] = agree(m, miss.total, 3 * Math.sqrt((miss.total * (1 - miss.total)) / (n.resumes || 1)) + 0.01, n.resumes, 10);
    setClass($("rtPill"), pc); setText($("rtPill"), pt);
    setText($("rtPred"), pct(miss.total)); setText($("rtSlow"), pct(miss.slow)); setText($("rtHang"), pct(miss.hang)); setText($("rtFail"), pct(miss.scriptFail, 2));
    const H = sim.hours, tot = sim.totalHours();
    setText($("pdN"), fmt(n.suspends));
    setText($("pdIdle"), fx(H.idle / 3600, 1) + " h");
    setText($("pdShare"), tot > 0 ? pct(H.idle / tot) : "–");
    const rp = P.reaper(c), md = n.downs ? n.downSum / n.downs : NaN;
    setText($("rpVal"), isFinite(md) ? fx(md / 60, 1) : "–");
    const [rc, rt] = agree(md, rp.meanWait, (3 * rp.maxWait) / Math.sqrt(12 * (n.downs || 1)) + 30, n.downs, 3);
    setClass($("rpPill"), rc); setText($("rpPill"), rt);
    setText($("rpPred"), fx(rp.meanWait / 60, 1) + " min"); setText($("rpMax"), fx(rp.maxWait / 60, 0) + " min");
    setText($("rpRuns"), fmt(sim.reaper.runs)); setText($("rpFix"), fmt(n.reaperFixes));
    setText($("rpDowns"), fmt(n.downs)); setText($("rpStr"), fx(H.stranded / 3600, 1) + " h");
    if (DIRTY.all) drawPowerDown();
    drawReaperLine();
    drawBoots();
  }
  function drawBoots() {
    const c = sim.cfg, b = P.boot(c.bootMin), xs = P.bootSamples(c.bootMin), miss = P.resumeMiss(c);
    const span = Math.max(c.resumeTimeout * 1.15, b.p99 * 1.25);
    const xStep = niceStep(span / 60, 6) * 60, xMax = Math.ceil(span / xStep) * xStep, bins = 48, bw = xMax / bins;
    const hist = (arr) => { const h = new Array(bins).fill(0); for (const x of arr) { const k = Math.floor(x / bw); if (k >= 0 && k < bins) h[k]++; } return h.map((v) => v / Math.max(1, arr.length)); };
    const pred = hist(xs), meas = hist(sim.bootTimes);
    const top = Math.max(0.01, ...pred, ...meas) * 1.15, yStep = niceStep(top, 4), yMax = Math.ceil(top / yStep) * yStep;
    const xt = [], yt = [];
    for (let v = 0; v <= xMax + 1e-6; v += xStep) xt.push([v, v === 0 ? "t = 0" : fmt(v / 60) + " min"]);
    for (let v = 0; v <= yMax + 1e-9; v += yStep) yt.push([v, fx(100 * v, yStep < 0.01 ? 1 : 0) + " %"]);
    const f = chartFrame($("bootChart"), xt, yt, xMax, yMax), g = f.g, d = f.d;
    const cut = Math.max(0, c.resumeTimeout - miss.lead);
    g.fillStyle = "rgba(255,82,64,.12)"; g.fillRect(f.X(Math.min(cut, xMax)), f.T, f.R - f.X(Math.min(cut, xMax)), f.B - f.T);
    g.fillStyle = "rgba(221,215,195,.32)";
    meas.forEach((v, k) => { if (v > 0) { const x0 = f.X(k * bw) + 0.5 * d, x1 = f.X((k + 1) * bw) - 0.5 * d; g.fillRect(x0, f.Y(v), x1 - x0, f.B - f.Y(v)); } });
    g.strokeStyle = "#74DBCF"; g.lineWidth = 2.2 * d; g.beginPath();
    pred.forEach((v, k) => { const x = f.X((k + 0.5) * bw); if (k) g.lineTo(x, f.Y(v)); else g.moveTo(x, f.Y(v)); });
    g.stroke();
    const x = f.X(Math.min(c.resumeTimeout, xMax));
    g.strokeStyle = "#FFB347"; g.lineWidth = 2 * d; g.beginPath(); g.moveTo(x, f.T); g.lineTo(x, f.B); g.stroke();
    g.fillStyle = "#FFB347"; g.textBaseline = "top"; g.textAlign = x > (f.L + f.R) / 2 ? "right" : "left";
    g.fillText(`ResumeTimeout ${fmt(c.resumeTimeout)} s`, x + (g.textAlign === "left" ? 6 : -6) * d, f.T + 4 * d);
  }
  function drawPowerDown() {
    const c = sim.cfg, ST = c.suspendTime, STO = c.suspendTimeout, span = (ST + STO) * 1.36;
    const X = (t) => 12 + 676 * (t / span), y0 = 34, h = 18;
    const lab = (t) => (t >= 120 ? fx(t / 60, t % 60 ? 1 : 0) + " min" : fmt(t) + " s");
    $("pdLine").innerHTML = `<svg viewBox="0 0 700 84" role="img" aria-label="Timeline of one node from its last job to powered down">` +
      `<rect x="${X(0)}" y="${y0}" width="${X(ST) - X(0)}" height="${h}" fill="#6f6d63"/>` +
      `<rect x="${X(ST)}" y="${y0}" width="${X(ST + STO) - X(ST)}" height="${h}" fill="#0072B2"/>` +
      `<rect x="${X(ST + STO)}" y="${y0}" width="${X(span) - X(ST + STO)}" height="${h}" fill="#0b0e0d" stroke="rgba(142,148,137,.5)"/>` +
      `<path d="M${X(ST)} ${y0 - 8} V${y0 + h + 6} M${X(ST + STO)} ${y0 - 8} V${y0 + h + 6}" stroke="#FFB347" stroke-width="2"/>` +
      `<text x="${X(ST) - 5}" y="${y0 - 12}" text-anchor="end" fill="#FFB347" font-family="Share Tech Mono, monospace" font-size="12.5">SuspendTime ${fmt(ST)} s</text>` +
      `<text x="${X(ST + STO) + 5}" y="${y0 - 12}" text-anchor="start" fill="#FFB347" font-family="Share Tech Mono, monospace" font-size="12.5">+ SuspendTimeout ${fmt(STO)} s</text>` +
      `<text x="${X(0)}" y="${y0 + h + 20}" fill="#DDD7C3" font-family="Share Tech Mono, monospace" font-size="12.5">last job ends</text>` +
      `<text x="${X(span) - 2}" y="${y0 + h + 20}" text-anchor="end" fill="#DDD7C3" font-family="Share Tech Mono, monospace" font-size="12.5">free to resume at ${lab(ST + STO)}</text></svg>`;
  }
  function drawReaperLine() {
    const I = sim.cfg.reaperMin, h0 = Math.floor(sim.t / 3600) * 3600, now = (sim.t - h0) / 60;
    const key = `${I}|${h0}|${Math.floor(now * 2)}`;
    if ($("rpLine")._k === key) return;
    $("rpLine")._k = key;
    const X = (m) => 14 + 672 * (m / 60), hh = G.stamp(h0).slice(11, 13);
    let s = `<svg viewBox="0 0 700 70" role="img" aria-label="Reaper runs over the current hour"><path d="M${X(0)} 38 H${X(60)}" stroke="rgba(221,215,195,.45)"/>`;
    for (let m = 0; m <= 60; m += I) {
      s += `<path d="M${X(m)} 28 V48" stroke="#74DBCF" stroke-width="2"/>` +
        `<text x="${X(m)}" y="64" text-anchor="${m === 0 ? "start" : m === 60 ? "end" : "middle"}" fill="#DDD7C3" font-family="Share Tech Mono, monospace" font-size="12">${m === 60 ? pad((Number(hh) + 1) % 24) + ":00" : hh + ":" + pad(m)}</text>`;
    }
    s += `<path d="M${X(now)} 14 V48" stroke="#DDD7C3" stroke-width="1.5"/><text x="${X(now)}" y="11" text-anchor="${now > 50 ? "end" : now < 10 ? "start" : "middle"}" fill="#DDD7C3" font-family="Share Tech Mono, monospace" font-size="12">now ${clock(sim.t).slice(0, 5)}</text></svg>`;
    $("rpLine").innerHTML = s;
  }

  /* ---------------- bay 04: workload ---------------- */
  function buildWork() {
    const share = (pairs) => { const w = pairs.reduce((a, p) => a + p[1], 0); return pairs.map(([v, x]) => `${v} (${fmt((100 * x) / w)} %)`).join(", "); };
    const rows = G.PARTITIONS.map((part) => [part, G.WORKLOADS[part]]).concat([["burst button", G.WORKLOADS.burst]]);
    $("jsRows").innerHTML = rows.map(([name, w]) => `<tr><td class="no">${name}</td><td class="q">${share(w.cpus)}</td><td class="q">${share(w.nodes)}</td><td class="num">${fmt(w.mean / 60)} min</td></tr>`).join("");
    $("ldRows").innerHTML = G.PARTITIONS.map((part) => `<tr><td class="no">${part}</td><td class="num" style="color:var(--amber)" id="ld-r-${part}"></td><td class="num" id="ld-c-${part}"></td>` +
      `<td class="num" id="ld-h-${part}"></td><td class="num" style="color:var(--cyan)" id="ld-b-${part}"></td><td class="num" id="ld-n-${part}"></td><td class="num" id="ld-k-${part}"></td><td class="num" style="color:var(--cyan)" id="ld-s-${part}"></td></tr>`).join("");
  }
  function renderWork() {
    const used = {};
    for (const part of G.PARTITIONS) used[part] = 0;
    for (const j of sim.jobs.values()) if (j.state === "RUNNING") used[j.part] += j.cpus * j.nodes;
    for (const L of P.load(sim.cfg)) {
      setText($("ld-r-" + L.part), fx(L.rate, 1)); setText($("ld-c-" + L.part), fx(L.cpus, 1)); setText($("ld-h-" + L.part), fx(L.hours, 2));
      setText($("ld-b-" + L.part), fmt(L.busy)); setText($("ld-n-" + L.part), fmt(used[L.part])); setText($("ld-k-" + L.part), fmt(L.capacity));
      setText($("ld-s-" + L.part), pct(L.share));
    }
  }

  /* ---------------- keys and switches ---------------- */
  function setReduced(on) { S.reduced = on; document.body.classList.toggle("reduced", on); }
  function wireKeys() {
    document.addEventListener("keydown", (e) => {
      if (e.metaKey || e.ctrlKey || e.altKey) return;
      const tag = (e.target.tagName || "").toLowerCase();
      if (tag === "input" || tag === "textarea") return;
      const k = e.key.toLowerCase();
      if (k >= "1" && k <= "6") { selectBay(BAYS[Number(k) - 1]); e.preventDefault(); }
      else if (k === " ") { setSpeed(S.speed ? 0 : S.lastSpeed); e.preventDefault(); }
      else if (k === "r") reset();
      else if (k === "b") sim.burst(G.BURST_JOBS);
      else if (k === "m") setReduced(!S.reduced);
      else if (k === "s") { S.scan = !S.scan; document.body.classList.toggle("noscan", !S.scan); }
    });
    for (const b of BAYS) $("tab-" + b).addEventListener("click", () => selectBay(b));
    $("logSeg").innerHTML = LOGS.map((l) => `<button data-f="${l[0]}" aria-pressed="false">${l[1]}</button>`).join("");
    $("logSeg").addEventListener("click", (e) => { const b = e.target.closest("button"); if (b) { S.logFilter = b.dataset.f; rebuildLog(); } });
    $("chart").addEventListener("pointermove", hoverChart);
    $("chart").addEventListener("pointerleave", () => { CH.hover = -1; CH.dirty = true; $("ctip").hidden = true; });
    window.addEventListener("hashchange", () => { if (location.hash !== S.hash) { readHash(); reset(); selectBay(S.bay); } });
    window.addEventListener("resize", () => { CH.dirty = true; DIRTY.all = true; });
    const mq = window.matchMedia ? window.matchMedia("(prefers-reduced-motion: reduce)") : null;
    setReduced(!!(mq && mq.matches));
    if (mq && mq.addEventListener) mq.addEventListener("change", (e) => setReduced(e.matches));
  }

  /* ---------------- main loop ---------------- */
  let last = performance.now(), frame = 0, lastSlow = 0;
  function loop(now) {
    const dt = Math.min(250, now - last);
    last = now; frame++;
    if (dt > 0) S.fps = S.fps * 0.94 + (1000 / dt) * 0.06;
    if (S.speed > 0) sim.runUntil(sim.t + (dt / 1000) * S.speed, 400000);
    const st = sim.status();
    if (now - S.countAt >= 1000) { S.countAt = now; renderCounters(); }
    if (S.bay === "cluster") {
      const live = new Set();
      for (const i of sim.live) live.add(i.name);
      renderLights(live);
    }
    if (S.bay === "scripts") appendLog();
    if (now - lastSlow > 150 || DIRTY.all) {
      lastSlow = now;
      if (S.bay === "cluster") { renderHistory(false); renderFaults(st); }
      else if (S.bay === "ec2") renderEc2();
      else if (S.bay === "slurm") renderSlurm();
      else if (S.bay === "work") renderWork();
      else if (S.bay === "readouts") {
        renderReadouts(st);
        if (sim.series.t.length !== CH.lastN) { CH.lastN = sim.series.t.length; CH.dirty = true; }
      } else if (S.bay === "scripts") renderMimic(st);
      DIRTY.all = false;
    }
    if (S.bay === "readouts" && (CH.dirty || (S.speed > 0 && frame % 20 === 0))) drawChart();
    requestAnimationFrame(loop);
  }

  /* ---------------- start ---------------- */
  buildControls();
  buildLights();
  buildMimic();
  wireKeys();
  readHash();
  reset();
  buildWork();
  selectBay(S.bay);
  renderHistory(true);
  if (document.fonts && document.fonts.ready) document.fonts.ready.then(() => { CH.dirty = true; DIRTY.all = true; });
  requestAnimationFrame(loop);
  // For the browser console: GhostCluster.sim is the running simulation.
  window.GhostCluster = { get sim() { return sim; }, S };
})();
