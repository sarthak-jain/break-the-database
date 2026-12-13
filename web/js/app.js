// Break The Database - browser front end.
//
// This file does three things and nothing else:
//   1. drives the Rust simulation forward once per animation frame,
//   2. draws whatever `snapshot()` says the world looks like,
//   3. turns button clicks into fault injections.
//
// There is no network code here, and no simulation logic either. The cluster,
// the clock, the packet loss and the safety checker all live in the .wasm.
// The browser is a dumb terminal with nice fonts.

import init, { Demo } from "../pkg/break_the_database.js";

const MODE_A = false;      // `quorumMode` argument to Demo
const MODE_B = true;
const CLUSTER = 5;

// ---------------------------------------------------------------- elements

const $ = (id) => document.getElementById(id);
const canvas = $("canvas");
const ctx = canvas.getContext("2d");

const el = {
  banner: $("banner"),
  bannerTitle: $("banner-title"),
  bannerDetail: $("banner-detail"),
  copyBug: $("copy-bug"),
  modeA: $("mode-a"),
  modeB: $("mode-b"),
  playpause: $("playpause"),
  speed: $("speed"),
  speedValue: $("speed-value"),
  clock: $("clock"),
  seed: $("seed"),
  newseed: $("newseed"),
  shouldBe: $("should-be"),
  verdictCard: $("verdict-card"),
  verdictNote: $("verdict-note"),
  nodelist: $("nodelist"),
  nodefaults: $("nodefaults"),
  violations: $("violations"),
  prove: $("prove"),
  share: $("share"),
  bootError: $("boot-error"),
  stats: {
    writes: $("st-writes"),
    reads: $("st-reads"),
    unknown: $("st-unknown"),
    delivered: $("st-delivered"),
    dropped: $("st-dropped"),
  },
};

// ------------------------------------------------------------------- state

let demo = null;
let quorumMode = MODE_A;
let seed = (Math.random() * 0xffffffff) >>> 0;
let running = true;
let stepsPerFrame = 60;
let lastSteps = 0;
let snap = null;
/** Short-lived visual packets, spawned from new traces each frame. */
let packets = [];
/** Expanding rings on nodes that just ran a timer tick. */
let pings = [];
const reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

// --------------------------------------------------------------- geometry

let geom = { nodes: [], client: { x: 0, y: 0, w: 0, h: 0 }, r: 30 };

function layout() {
  const dpr = window.devicePixelRatio || 1;
  const w = canvas.clientWidth;
  const h = canvas.clientHeight;
  canvas.width = Math.round(w * dpr);
  canvas.height = Math.round(h * dpr);
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

  // Client on the left, cluster in a ring on the right. Replica-to-replica
  // messages then travel across the ring and client traffic crosses the gap,
  // so the two kinds of conversation are visually separate.
  const cx = w * 0.63;
  const cy = h * 0.5;
  const ring = Math.min(w * 0.23, h * 0.36);
  geom.r = Math.max(20, Math.min(32, ring * 0.26));

  geom.nodes = [];
  for (let i = 0; i < CLUSTER; i++) {
    const a = -Math.PI / 2 + (i * 2 * Math.PI) / CLUSTER;
    geom.nodes.push({ x: cx + ring * Math.cos(a), y: cy + ring * Math.sin(a) });
  }
  geom.client = { x: w * 0.13, y: cy, w: 96, h: 58 };
}

/** Where a message to or from `id` starts and ends. */
function pos(id) {
  if (id < CLUSTER) return geom.nodes[id];
  return { x: geom.client.x, y: geom.client.y };
}

// ----------------------------------------------------------------- drawing

const COLOR = {
  bg: "#080b10",
  link: "#141d28",
  linkCut: "#4a1c1a",
  leader: "#f0b429",
  candidate: "#a78bfa",
  follower: "#46566a",
  down: "#39414d",
  client: "#58a6ff",
  good: "#3fb950",
  bad: "#f85149",
  ink: "#e6edf3",
  dim: "#6b7a8a",
};

function roleColor(n) {
  if (n.crashed) return COLOR.down;
  if (n.paused) return COLOR.leader;
  if (n.role === "leader") return COLOR.leader;
  if (n.role === "candidate") return COLOR.candidate;
  return COLOR.follower;
}

function draw(now) {
  const w = canvas.clientWidth;
  const h = canvas.clientHeight;
  ctx.fillStyle = COLOR.bg;
  ctx.fillRect(0, 0, w, h);
  if (!snap) return;

  drawLinks();
  drawPackets(now);
  drawPings(now);
  for (let i = 0; i < CLUSTER; i++) drawNode(snap.nodes[i], geom.nodes[i], now);
  drawClient(now);
}

function drawLinks() {
  ctx.lineWidth = 1;
  for (let a = 0; a < CLUSTER; a++) {
    for (let b = a + 1; b < CLUSTER; b++) {
      ctx.strokeStyle = COLOR.link;
      line(geom.nodes[a], geom.nodes[b]);
    }
    // Client link. Drawn brighter when it is the node the client believes is
    // the leader, so you can see the client chasing a leader around.
    const isHint = snap.client.leaderHint === a;
    ctx.strokeStyle = isHint ? "#1c3350" : COLOR.link;
    ctx.lineWidth = isHint ? 1.6 : 1;
    line(geom.client, geom.nodes[a]);
    ctx.lineWidth = 1;
  }
}

function line(p, q) {
  ctx.beginPath();
  ctx.moveTo(p.x, p.y);
  ctx.lineTo(q.x, q.y);
  ctx.stroke();
}

function drawPackets(now) {
  for (const p of packets) {
    const age = (now - p.born) / p.life;
    if (age >= 1) continue;
    const from = pos(p.from);
    const to = pos(p.to);
    // A dropped packet gets part of the way and dies there.
    const travel = p.kind === "dropped" ? age * 0.55 : age;
    const x = from.x + (to.x - from.x) * travel;
    const y = from.y + (to.y - from.y) * travel;
    const fade = p.kind === "dropped" ? 1 - age : 1 - age * age;

    if (p.kind === "dropped") {
      ctx.strokeStyle = `rgba(248, 81, 73, ${fade})`;
      ctx.lineWidth = 1.8;
      const s = 4;
      ctx.beginPath();
      ctx.moveTo(x - s, y - s); ctx.lineTo(x + s, y + s);
      ctx.moveTo(x + s, y - s); ctx.lineTo(x - s, y + s);
      ctx.stroke();
    } else {
      const col = p.client ? "88, 166, 255" : "154, 168, 182";
      const r = p.kind === "buffered" ? 2 : 3;
      ctx.fillStyle = `rgba(${col}, ${fade})`;
      ctx.beginPath();
      ctx.arc(x, y, r, 0, Math.PI * 2);
      ctx.fill();
    }
  }
  packets = packets.filter((p) => now - p.born < p.life);
}

function drawPings(now) {
  for (const p of pings) {
    const age = (now - p.born) / p.life;
    if (age >= 1) continue;
    const c = pos(p.node);
    ctx.strokeStyle = `rgba(110, 128, 148, ${0.3 * (1 - age)})`;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.arc(c.x, c.y, geom.r + 4 + age * 10, 0, Math.PI * 2);
    ctx.stroke();
  }
  pings = pings.filter((p) => now - p.born < p.life);
}

function drawNode(n, p, now) {
  const r = geom.r;
  const col = roleColor(n);
  const down = n.crashed || n.paused;

  // A leader that is actually leading gets a soft glow. Cheap, but it is the
  // thing your eye should land on first.
  if (n.role === "leader" && !down) {
    const g = ctx.createRadialGradient(p.x, p.y, r * 0.5, p.x, p.y, r * 2.2);
    g.addColorStop(0, "rgba(240, 180, 41, 0.16)");
    g.addColorStop(1, "rgba(240, 180, 41, 0)");
    ctx.fillStyle = g;
    ctx.beginPath();
    ctx.arc(p.x, p.y, r * 2.2, 0, Math.PI * 2);
    ctx.fill();
  }

  ctx.beginPath();
  ctx.arc(p.x, p.y, r, 0, Math.PI * 2);
  ctx.fillStyle = n.crashed ? "#0e1319" : n.paused ? "#241e10" : "#131a23";
  ctx.fill();
  ctx.setLineDash(down || n.role === "candidate" ? [4, 3] : []);
  ctx.strokeStyle = col;
  ctx.lineWidth = n.role === "leader" && !down ? 2.6 : 1.6;
  ctx.stroke();
  ctx.setLineDash([]);

  // Node id, then a one-letter role badge so the colour is never the only cue.
  ctx.fillStyle = down ? COLOR.dim : COLOR.ink;
  ctx.font = "600 17px ui-monospace, Menlo, Consolas, monospace";
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillText(String(n.id), p.x, p.y - 1);

  const badge = n.crashed ? "\u2715" : n.paused ? "\u23F8" : n.role[0].toUpperCase();
  ctx.font = "600 9px system-ui, sans-serif";
  ctx.fillStyle = n.crashed || n.paused ? COLOR.bad : col;
  ctx.fillText(badge, p.x, p.y + r - 7);

  // Value badge: what this replica thinks the counter is. Green when it
  // matches what the client was promised, red when it does not. This is the
  // single most important pixel on the page.
  const label = n.value === undefined || n.value === null ? "\u2014" : String(n.value);
  const agrees = snap.shouldBe === undefined || snap.shouldBe === null
    ? true
    : n.value === snap.shouldBe;
  ctx.font = "600 12px ui-monospace, Menlo, Consolas, monospace";
  const tw = ctx.measureText(label).width + 12;
  const bx = p.x - tw / 2;
  const by = p.y + r + 6;
  ctx.fillStyle = agrees ? "rgba(63, 185, 80, 0.14)" : "rgba(248, 81, 73, 0.18)";
  roundRect(bx, by, tw, 18, 5);
  ctx.fill();
  ctx.strokeStyle = agrees ? "rgba(63, 185, 80, 0.5)" : "rgba(248, 81, 73, 0.6)";
  ctx.lineWidth = 1;
  roundRect(bx, by, tw, 18, 5);
  ctx.stroke();
  ctx.fillStyle = agrees ? COLOR.good : COLOR.bad;
  ctx.fillText(label, p.x, by + 9);

  // Term, for mode B. Mode A has no terms, which is the whole problem, so it
  // shows nothing here and the absence is the point.
  if (snap.mode === "quorum") {
    ctx.font = "10px ui-monospace, Menlo, Consolas, monospace";
    ctx.fillStyle = COLOR.dim;
    ctx.fillText(`T${n.term}`, p.x, by + 28);
  }

  // Log bar: total length in grey, committed prefix in colour.
  if (n.logLen > 0) {
    const bw = r * 1.7;
    const bx2 = p.x - bw / 2;
    const by2 = p.y - r - 11;
    ctx.fillStyle = "#1b2531";
    ctx.fillRect(bx2, by2, bw, 3);
    const frac = Math.min(1, n.commit / Math.max(1, n.logLen));
    ctx.fillStyle = down ? COLOR.down : col;
    ctx.fillRect(bx2, by2, bw * frac, 3);
  }
}

function drawClient(now) {
  const c = geom.client;
  const { w, h } = c;
  const x = c.x - w / 2;
  const y = c.y - h / 2;

  ctx.fillStyle = "#101c2b";
  roundRect(x, y, w, h, 8);
  ctx.fill();
  ctx.strokeStyle = COLOR.client;
  ctx.lineWidth = 1.6;
  roundRect(x, y, w, h, 8);
  ctx.stroke();

  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillStyle = COLOR.client;
  ctx.font = "600 11px system-ui, sans-serif";
  ctx.fillText("CLIENT", c.x, y + 15);

  ctx.fillStyle = COLOR.ink;
  ctx.font = "600 15px ui-monospace, Menlo, Consolas, monospace";
  ctx.fillText(`#${snap.client.completed}`, c.x, c.y + 4);

  ctx.fillStyle = COLOR.dim;
  ctx.font = "9px system-ui, sans-serif";
  ctx.fillText(snap.client.waiting ? "waiting\u2026" : "thinking", c.x, y + h - 12);

  if (snap.client.waiting && !reduceMotion) {
    const pulse = 0.5 + 0.5 * Math.sin(now / 220);
    ctx.fillStyle = `rgba(88, 166, 255, ${0.25 + 0.55 * pulse})`;
    ctx.beginPath();
    ctx.arc(x + w - 9, y + 9, 3.2, 0, Math.PI * 2);
    ctx.fill();
  }
}

function roundRect(x, y, w, h, r) {
  ctx.beginPath();
  ctx.moveTo(x + r, y);
  ctx.arcTo(x + w, y, x + w, y + h, r);
  ctx.arcTo(x + w, y + h, x, y + h, r);
  ctx.arcTo(x, y + h, x, y, r);
  ctx.arcTo(x, y, x + w, y, r);
  ctx.closePath();
}

// -------------------------------------------------------------- side panel

const ROLE_WORD = { leader: "leader", candidate: "candidate", follower: "follower" };
const VIOLATION_WORD = {
  lostAckedWrite: "Lost an acknowledged write",
  staleRead: "Stale read",
  phantomValue: "Value nobody wrote",
  divergedAfterHealing: "Replica diverged after healing",
};

let lastViolationCount = -1;

function updatePanel() {
  if (!snap) return;

  el.clock.textContent = snap.now.toLocaleString();
  el.seed.textContent = snap.seed;

  const promised = snap.shouldBe;
  el.shouldBe.textContent = promised === undefined || promised === null ? "\u2014" : promised;

  const live = snap.nodes.filter((n) => !n.crashed);
  const agreed = live.length > 0 && live.every((n) => n.value === promised);
  el.verdictCard.classList.toggle("agreed", promised != null && agreed);
  el.verdictCard.classList.toggle("disagreed", promised != null && !agreed);

  if (promised == null) {
    el.verdictNote.textContent = "No write has been acknowledged yet.";
  } else if (live.length < 3) {
    // A 5-node quorum promises to survive 2 failures, not 3. Saying so is
    // the difference between an honest demo and a rigged one.
    el.verdictNote.textContent =
      `Only ${live.length} of 5 replicas are running. A five-node quorum promises to ` +
      `survive two failures, so past that the cluster is allowed to stop answering ` +
      `\u2014 and nothing it does here counts for or against it.`;
  } else if (agreed) {
    el.verdictNote.textContent = `All ${live.length} running replicas agree with it.`;
  } else {
    el.verdictNote.textContent =
      "Some replicas disagree. Mid-flight that is normal \u2014 a follower learns a " +
      "commit on the leader's next heartbeat. Use Settle & check to find out if it is real.";
  }

  // Text mirror of the canvas, so the state is available to a screen reader
  // and to anyone who just prefers reading numbers.
  el.nodelist.replaceChildren(...snap.nodes.map((n) => {
    const li = document.createElement("li");
    const status = n.crashed ? "down" : n.paused ? "paused" : ROLE_WORD[n.role];
    const roleClass = n.crashed || n.paused ? "role-down" : `role-${n.role}`;
    const val = n.value === undefined || n.value === null ? "\u2014" : n.value;
    const valClass = promised == null ? "val-none" : n.value === promised ? "val-ok" : "val-bad";
    li.innerHTML =
      `<span class="nid">${n.id}</span>` +
      `<span class="role ${roleClass}">${status}</span>` +
      `<span class="meta">${snap.mode === "quorum" ? `T${n.term} ` : ""}${n.commit}/${n.logLen}</span>` +
      `<span class="val ${valClass}">${val}</span>`;
    return li;
  }));

  el.stats.writes.textContent = snap.stats.ackedWrites.toLocaleString();
  el.stats.reads.textContent = snap.stats.ackedReads.toLocaleString();
  el.stats.unknown.textContent = snap.stats.unknown.toLocaleString();
  el.stats.delivered.textContent = snap.stats.delivered.toLocaleString();
  el.stats.dropped.textContent = snap.stats.dropped.toLocaleString();

  if (snap.violations.length !== lastViolationCount) {
    lastViolationCount = snap.violations.length;
    if (snap.violations.length === 0) {
      el.violations.innerHTML = '<li class="none">None yet. Keep trying.</li>';
    } else {
      el.violations.replaceChildren(...snap.violations.slice(-20).reverse().map((v) => {
        const li = document.createElement("li");
        li.className = "v";
        li.innerHTML =
          `<span class="vkind">${VIOLATION_WORD[v.kind] ?? v.kind}</span>` +
          `<span class="vat">t=${v.at}ms</span> ${escapeHtml(v.detail)}`;
        return li;
      }));
    }
  }

  const broken = snap.broken;
  el.banner.hidden = !broken;
  if (broken) {
    const v = snap.violations[0];
    el.bannerTitle.textContent =
      snap.mode === "quorum" ? "You broke the safe one." : "You broke it.";
    el.bannerDetail.textContent = `${VIOLATION_WORD[v.kind] ?? v.kind} \u2014 ${v.detail}`;
  }
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

// ------------------------------------------------------------- frame loop

function harvestTraces() {
  // Every simulator step produces exactly one trace, so the number of new
  // traces is the growth in the step counter - capped by the window the Rust
  // side keeps. No ids needed, and nothing to get out of sync.
  const grown = snap.steps - lastSteps;
  lastSteps = snap.steps;
  if (grown <= 0 || reduceMotion) return;

  const fresh = snap.recent.slice(Math.max(0, snap.recent.length - grown));
  const now = performance.now();
  for (const t of fresh) {
    if (t.kind === "ticked") {
      if (pings.length < 40) pings.push({ node: t.node, born: now, life: 420 });
      continue;
    }
    if (packets.length > 300) break;
    packets.push({
      from: t.from,
      to: t.to,
      kind: t.kind,
      client: t.from === CLUSTER || t.to === CLUSTER,
      born: now,
      life: t.kind === "dropped" ? 520 : 420,
    });
  }
}

function frame(now) {
  if (running && demo) demo.step(stepsPerFrame);
  if (demo) {
    snap = demo.snapshot();
    harvestTraces();
    updatePanel();
  }
  draw(now);
  requestAnimationFrame(frame);
}

// ------------------------------------------------------------- share links

function encodeReplay(json) {
  const bytes = new TextEncoder().encode(json);
  let bin = "";
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function decodeReplay(token) {
  const b64 = token.replace(/-/g, "+").replace(/_/g, "/");
  const bin = atob(b64);
  const bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
  return new TextDecoder().decode(bytes);
}

function shareUrl() {
  const token = encodeReplay(demo.shareLink());
  return `${location.origin}${location.pathname}#r=${token}`;
}

async function copyShare(button) {
  const url = shareUrl();
  const original = button.textContent;
  try {
    await navigator.clipboard.writeText(url);
    button.textContent = "Copied";
  } catch {
    // Clipboard needs a secure context and permission. Fall back to the
    // address bar, which at least makes the link copyable by hand.
    location.hash = `r=${encodeReplay(demo.shareLink())}`;
    button.textContent = "In the address bar";
  }
  setTimeout(() => { button.textContent = original; }, 1600);
}

// ---------------------------------------------------------------- controls

function rebuild(newSeed = seed, mode = quorumMode) {
  seed = newSeed;
  quorumMode = mode;
  if (demo) demo.free();
  demo = new Demo(seed, quorumMode);
  resetView();
}

function resetView() {
  lastSteps = 0;
  lastViolationCount = -1;
  packets = [];
  pings = [];
  snap = demo.snapshot();
  el.banner.hidden = true;
  syncModeButtons();
  updatePanel();
}

function syncModeButtons() {
  el.modeA.setAttribute("aria-pressed", String(!quorumMode));
  el.modeB.setAttribute("aria-pressed", String(quorumMode));
}

function setRunning(on) {
  running = on;
  el.playpause.textContent = on ? "Pause" : "Play";
  el.playpause.setAttribute("aria-pressed", String(!on));
}

function buildNodeChips() {
  el.nodefaults.replaceChildren(...Array.from({ length: CLUSTER }, (_, i) => {
    const chip = document.createElement("div");
    chip.className = "nodechip";
    chip.innerHTML =
      `<span class="who">node ${i}</span>` +
      `<span class="pair">` +
      `<button class="btn" data-kill="${i}">Kill</button>` +
      `<button class="btn" data-pause="${i}">Pause</button>` +
      `</span>`;
    return chip;
  }));
}

function refreshNodeChips() {
  if (!snap) return;
  for (const b of el.nodefaults.querySelectorAll("[data-kill]")) {
    const n = snap.nodes[Number(b.dataset.kill)];
    b.textContent = n.crashed ? "Revive" : "Kill";
    b.setAttribute("aria-pressed", String(n.crashed));
  }
  for (const b of el.nodefaults.querySelectorAll("[data-pause]")) {
    const n = snap.nodes[Number(b.dataset.pause)];
    b.textContent = n.paused ? "Resume" : "Pause";
    b.setAttribute("aria-pressed", String(n.paused));
  }
}

function wire() {
  el.modeA.addEventListener("click", () => rebuild(seed, MODE_A));
  el.modeB.addEventListener("click", () => rebuild(seed, MODE_B));
  el.newseed.addEventListener("click", () => rebuild((Math.random() * 0xffffffff) >>> 0));
  el.playpause.addEventListener("click", () => setRunning(!running));

  el.speed.addEventListener("input", () => {
    stepsPerFrame = Number(el.speed.value);
    el.speedValue.textContent = stepsPerFrame;
  });

  el.nodefaults.addEventListener("click", (e) => {
    const b = e.target.closest("button");
    if (!b) return;
    if (b.dataset.kill !== undefined) {
      const i = Number(b.dataset.kill);
      snap.nodes[i].crashed ? demo.revive(i) : demo.kill(i);
    } else if (b.dataset.pause !== undefined) {
      const i = Number(b.dataset.pause);
      snap.nodes[i].paused ? demo.resume(i) : demo.pause(i);
    }
    snap = demo.snapshot();
    refreshNodeChips();
  });

  document.querySelectorAll("[data-fault]").forEach((b) => {
    b.addEventListener("click", () => {
      switch (b.dataset.fault) {
        case "split": demo.split(1); break;
        case "drop": demo.dropProb(0.3); break;
        case "slow": demo.slowLinks(80); break;
        case "isolate-client":
          for (let i = 0; i < CLUSTER; i++) demo.cut(CLUSTER, i);
          break;
        case "heal": demo.healAll(); break;
      }
      snap = demo.snapshot();
      refreshNodeChips();
    });
  });

  el.prove.addEventListener("click", () => {
    const before = el.prove.textContent;
    el.prove.textContent = "Settling\u2026";
    // Let the label paint before the synchronous settle run blocks the thread.
    requestAnimationFrame(() => {
      demo.quiesceAndCheck();
      snap = demo.snapshot();
      lastSteps = snap.steps;
      refreshNodeChips();
      updatePanel();
      el.prove.textContent = before;
    });
  });

  el.share.addEventListener("click", () => copyShare(el.share));
  el.copyBug.addEventListener("click", () => copyShare(el.copyBug));

  window.addEventListener("resize", layout);
  // Spacebar is the obvious key for pause, as long as focus is not on a control.
  window.addEventListener("keydown", (e) => {
    if (e.code === "Space" && !e.target.closest("button, input")) {
      e.preventDefault();
      setRunning(!running);
    }
  });
}

// -------------------------------------------------------------------- boot

async function main() {
  await init();

  const hash = location.hash.match(/^#r=(.+)$/);
  if (hash) {
    // Somebody shared a bug. Rebuild their exact run and stop there, so the
    // first thing they see is the state the reporter saw.
    try {
      demo = Demo.fromReplay(decodeReplay(hash[1]));
      const s = demo.snapshot();
      seed = s.seed;
      quorumMode = s.mode === "quorum";
      setRunning(false);
    } catch (err) {
      el.bootError.hidden = false;
      el.bootError.textContent = `That share link could not be read (${err}). Starting a fresh run.`;
    }
  }
  if (!demo) demo = new Demo(seed, quorumMode);

  buildNodeChips();
  wire();
  layout();
  resetView();
  refreshNodeChips();
  el.speedValue.textContent = stepsPerFrame;
  el.speed.value = stepsPerFrame;
  setRunning(running);
  requestAnimationFrame(frame);
}

main().catch((err) => {
  el.bootError.hidden = false;
  el.bootError.textContent =
    `Could not start the simulation: ${err}. ` +
    `This page needs WebAssembly and to be served over http:// or https:// (not file://).`;
});
