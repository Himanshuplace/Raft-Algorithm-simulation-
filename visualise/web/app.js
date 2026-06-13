/* app.js — the Raft visual debugger (detailed edition).
 *
 * The mental model: the server streams an ordered list of trace EVENTS, each
 * one saying "node N executed source line L, here is its full state now".
 * That list is a complete recording of the cluster's life — so this UI is a
 * time machine, not a dashboard:
 *
 *   - the CURSOR selects one event; everything you see (cluster diagram,
 *     log matrix, KV tables, code line) is reconstructed AS OF that event;
 *   - LIVE mode keeps the cursor glued to the newest event and animates
 *     RPC "flights" between nodes as they happen;
 *   - step/play/back move the cursor without touching the cluster at all.
 *
 * Everything is derived from `events[]` — deliberately no other state, which
 * is itself a tiny lesson in replicated-log thinking: a log plus a
 * deterministic reducer gives you any past state for free.
 */

"use strict";

/* ────────────────────────── state ────────────────────────── */

const events = [];        // every event received, in seq order
let cursor = -1;          // index into events[] of the selected event
let live = true;          // cursor follows the stream?
let playTimer = null;     // auto-replay interval handle
let filterText = "";      // timeline text filter
const sourceCache = {};   // file → Promise<string[]> of source lines
let renderQueued = false; // rAF coalescing for bursty streams
let activeTab = "code";

/* Timeline visibility chips. Categories group event names; the chatty rpc
 * send/recv pair is OFF by default so heartbeats don't drown the story. */
const CATEGORIES = {
  election:    ["election_timeout", "become_candidate", "become_leader", "become_follower", "vote_granted", "vote_denied", "step_down"],
  replication: ["append_ok", "append_reject", "log_append", "log_truncate", "commit_advance", "apply"],
  rpc:         ["rpc_send", "rpc_recv"],
  snapshot:    ["snapshot_taken", "snapshot_installed"],
  client:      ["client_request"],
  network:     ["rpc_dropped"],
  membership:  ["config_change"],
  lifecycle:   ["node_start", "node_down", "persist"],
};
const catOf = {};
for (const [cat, names] of Object.entries(CATEGORIES)) for (const n of names) catOf[n] = cat;
const catEnabled = Object.fromEntries(Object.keys(CATEGORIES).map((c) => [c, c !== "rpc"]));
const nodeEnabled = {}; // node id → bool (chips created on first sighting)

/* Stable node colors: hash the id onto a palette so n1 is always the same
 * shade everywhere (chips, diagram, matrix, KV table). */
const nodePalette = ["#58a6ff", "#3fb950", "#e3b341", "#f0883e", "#bc8cff", "#39c5cf", "#ff7b72"];
function nodeColor(id) {
  let h = 0;
  for (const ch of id) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
  return nodePalette[h % nodePalette.length];
}

const $ = (sel) => document.querySelector(sel);

/* ────────────────────────── event intake (SSE) ────────────────────────── */

const es = new EventSource("/events");

es.onopen = () => { $("#conn").textContent = "live stream"; $("#conn").className = "badge on"; };
es.onerror = () => { $("#conn").textContent = "reconnecting…"; $("#conn").className = "badge off"; };

es.onmessage = (m) => {
  let ev;
  try { ev = JSON.parse(m.data); } catch { return; }
  events.push(ev);
  ensureNodeChip(ev.node);
  appendTimelineRow(ev, events.length - 1);

  if (ev.lang) $("#lang-badge").textContent = ev.lang === "go" ? "Go cluster" : ev.lang === "rust" ? "Rust cluster" : ev.lang;

  // Animate the message crossing the wire (live mode only — when stepping,
  // the selected event's static arrow tells the story instead).
  if (live && ev.rpc && ev.rpc.dir === "send") launchFlight(ev.node, ev.rpc.peer, ev.rpc.type);

  if (live) cursor = events.length - 1;
  queueRender();
};

/* ────────────────────────── derived cluster state ──────────────────────────
 *
 * Reduce events[0..cursor] into "what does each node look like right now".
 * Incremental cache: stepping forward (the common case, and live mode) only
 * folds in the new events instead of replaying from zero.
 */
const derived = { idx: -1, nodes: {} };

function clusterStateAt(idx) {
  if (idx < derived.idx) { derived.idx = -1; derived.nodes = {}; } // time-travel back: replay
  for (let i = derived.idx + 1; i <= idx && i < events.length; i++) {
    const ev = events[i];
    if (!ev.node) continue;
    const n = derived.nodes[ev.node] ?? (derived.nodes[ev.node] = { state: null, down: false });
    if (ev.event === "node_down") {
      n.down = true;
    } else {
      n.down = false;
      if (ev.state) n.state = ev.state;
    }
  }
  derived.idx = Math.min(idx, events.length - 1);
  return derived.nodes;
}

/* ────────────────────────── rendering ────────────────────────── */

function queueRender() {
  if (renderQueued) return;
  renderQueued = true;
  requestAnimationFrame(() => {
    renderQueued = false;
    renderAll();
  });
}

function renderAll() {
  $("#cursor-pos").textContent = `${cursor + 1} / ${events.length}`;
  highlightTimelineSelection();
  const nodes = clusterStateAt(cursor);
  renderHeaderStats(nodes);
  renderCluster(nodes);
  renderLogMatrix(nodes);
  renderNodeSelect(nodes);
  renderPartitionChips(nodes);
  renderEventDetail();
  renderInspector(nodes);
}

function renderHeaderStats(nodes) {
  let leader = "—", maxTerm = 0, up = 0, total = 0;
  for (const [id, n] of Object.entries(nodes)) {
    total++;
    if (!n.down) up++;
    if (n.state) {
      maxTerm = Math.max(maxTerm, n.state.term);
      if (!n.down && n.state.role === "leader") leader = id;
    }
  }
  $("#stat-leader").textContent = leader;
  $("#stat-term").textContent = maxTerm || "—";
  $("#stat-alive").textContent = total ? `${up}/${total}` : "—";
}

/* ── the cluster diagram (SVG) ──
 * Nodes on a circle. Color = role; dashed = dead; the outer ring is the
 * node's ELECTION TIMER, draining toward zero (full ring = just reset,
 * empty = about to campaign). Red dashed chords = partitions. One static
 * arrow = the RPC of the selected event; moving dots = live flights.
 */
let lastPos = {}; // node id → {x,y}, shared with the flight animator

function renderCluster(nodes) {
  const svg = $("#cluster");
  const ids = Object.keys(nodes).sort();
  const W = 560, H = 360, cx = W / 2, cy = H / 2 - 6, R = Math.min(W, H) / 2 - 70;

  const pos = {};
  ids.forEach((id, i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / Math.max(ids.length, 1);
    pos[id] = { x: cx + R * Math.cos(a), y: cy + R * Math.sin(a) };
  });
  lastPos = pos;

  let out = `<defs><marker id="arrowhead" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto">
    <polygon points="0 0, 7 3.5, 0 7" fill="currentColor"/></marker></defs>`;

  // Partition chords first (under the nodes): one line per blocked pair.
  const drawn = new Set();
  for (const id of ids) {
    const st = nodes[id].state;
    if (!st || !st.blockedPeers) continue;
    for (const other of st.blockedPeers) {
      if (!pos[other]) continue;
      const key = [id, other].sort().join("|");
      if (drawn.has(key)) continue;
      drawn.add(key);
      out += `<line class="partition-line" x1="${pos[id].x}" y1="${pos[id].y}" x2="${pos[other].x}" y2="${pos[other].y}"/>`;
    }
  }

  // The selected event's RPC, as a curved arrow between the two endpoints.
  const sel = events[cursor];
  if (sel && sel.rpc && pos[sel.node] && pos[sel.rpc.peer]) {
    const from = sel.rpc.dir === "send" ? sel.node : sel.rpc.peer;
    const to = sel.rpc.dir === "send" ? sel.rpc.peer : sel.node;
    const a = pos[from], b = pos[to];
    const mx = (a.x + b.x) / 2 + (a.y - b.y) * 0.18;
    const my = (a.y + b.y) / 2 + (b.x - a.x) * 0.18;
    out += `<path class="rpc-arrow ${sel.rpc.dir}" style="color:inherit" d="M ${a.x} ${a.y} Q ${mx} ${my} ${b.x} ${b.y}"/>`;
    out += `<text class="rpc-label" x="${mx}" y="${my - 4}">${sel.rpc.type}${sel.rpc.dir === "drop" ? " ✕" : ""}</text>`;
  }

  // Who leads, for the per-peer match annotations.
  let leaderId = null;
  for (const id of ids) if (!nodes[id].down && nodes[id].state?.role === "leader") leaderId = id;
  const match = leaderId ? nodes[leaderId].state.match ?? {} : {};

  for (const id of ids) {
    const { state: st, down } = nodes[id];
    const { x, y } = pos[id];
    const role = down ? "dead" : (st?.role ?? "follower");
    out += `<g>`;

    // Election-timer ring (followers/candidates only): fraction of the
    // 800 ms max timeout remaining at the moment this state was captured.
    out += `<circle class="timer-ring" cx="${x}" cy="${y}" r="33"/>`;
    if (!down && st && st.electionInMs >= 0) {
      const frac = Math.max(0, Math.min(1, st.electionInMs / 800));
      const circ = 2 * Math.PI * 33;
      out += `<circle class="timer-arc ${role}" cx="${x}" cy="${y}" r="33"
        stroke-dasharray="${(frac * circ).toFixed(1)} ${circ.toFixed(1)}"/>`;
    }

    out += `<circle class="node-circle ${role}" cx="${x}" cy="${y}" r="26"/>`;
    if (role === "leader") out += `<text class="crown" x="${x}" y="${y - 37}">👑</text>`;
    out += `<text class="node-label" x="${x}" y="${y + 1}">${id}</text>`;
    out += `<text class="node-sub ${role}" x="${x}" y="${y + 13}">${down ? "DOWN" : "t" + (st?.term ?? "?")}</text>`;
    if (!down && st) {
      out += `<text class="node-sub" x="${x}" y="${y + 47}">${st.role} · commit ${st.commitIndex} · applied ${st.lastApplied}</text>`;
      const extra = [];
      if (st.votedFor) extra.push(`voted ${st.votedFor}`);
      if (st.electionInMs >= 0) extra.push(`timeout in ${st.electionInMs}ms`);
      if (extra.length) out += `<text class="node-sub" x="${x}" y="${y + 58}">${extra.join(" · ")}</text>`;
      if (leaderId && id !== leaderId && match[id] !== undefined) {
        out += `<text class="node-sub matchinfo" x="${x}" y="${y + 69}">leader match: ${match[id]}</text>`;
      }
    }
    out += `</g>`;
  }

  out += `<g id="flightlayer"></g>`; // moving dots live here (see animator)
  svg.innerHTML = out;
}

/* ── live RPC flights: little dots that travel sender → receiver ── */
const flights = [];
let flightLoopOn = false;

function launchFlight(from, to, type) {
  flights.push({ from, to, type, t0: performance.now(), dur: 380 });
  if (!flightLoopOn) {
    flightLoopOn = true;
    requestAnimationFrame(flightTick);
  }
}

function flightTick(now) {
  const layer = $("#flightlayer");
  for (let i = flights.length - 1; i >= 0; i--) {
    if (now - flights[i].t0 > flights[i].dur) flights.splice(i, 1);
  }
  if (layer) {
    let out = "";
    for (const f of flights) {
      const a = lastPos[f.from], b = lastPos[f.to];
      if (!a || !b) continue;
      const t = (now - f.t0) / f.dur;
      out += `<circle class="flight ${f.type}" r="4" cx="${a.x + (b.x - a.x) * t}" cy="${a.y + (b.y - a.y) * t}"/>`;
    }
    layer.innerHTML = out;
  }
  if (flights.length) requestAnimationFrame(flightTick);
  else { flightLoopOn = false; if (layer) layer.innerHTML = ""; }
}

/* ── the aligned log matrix: the Raft-paper figure, live ──
 * One column per log index, one row per node, so divergence, repair, lag,
 * and compaction are visible as SHAPES. Under each follower's row, ▲ marks
 * the leader's matchIndex for it (how far the leader KNOWS it has).
 */
function renderLogMatrix(nodes) {
  const ids = Object.keys(nodes).sort();
  if (!ids.length) { $("#logmatrix").innerHTML = `<span class="dim">waiting for trace events…</span>`; return; }

  // Visible window: highest ~24 indices across everyone's log.
  let maxLast = 1;
  for (const id of ids) {
    const st = nodes[id].state;
    if (st) maxLast = Math.max(maxLast, st.logLastIndex, st.snapshotLastIndex);
  }
  const COLS = 24;
  const lo = Math.max(1, maxLast - COLS + 1);

  let leaderId = null;
  for (const id of ids) if (!nodes[id].down && nodes[id].state?.role === "leader") leaderId = id;
  const match = leaderId ? nodes[leaderId].state.match ?? {} : {};
  const next = leaderId ? nodes[leaderId].state.next ?? {} : {};

  let html = `<table><tr><th></th>`;
  for (let i = lo; i <= maxLast; i++) html += `<th>${i}</th>`;
  html += `<th></th></tr>`;

  for (const id of ids) {
    const { state: st, down } = nodes[id];
    html += `<tr><td class="who" style="color:${nodeColor(id)}">${id}${id === leaderId ? " 👑" : ""}</td>`;
    if (!st) { html += `<td class="meta" colspan="${maxLast - lo + 2}">no data yet</td></tr>`; continue; }

    const byIndex = {};
    for (const e of st.log ?? []) byIndex[e.index] = e;

    for (let i = lo; i <= maxLast; i++) {
      if (i <= st.snapshotLastIndex) {
        html += `<td><div class="cell snap" title="index ${i}: compacted into ${id}'s snapshot (boundary @${st.snapshotLastIndex})">⛁</div></td>`;
      } else if (byIndex[i]) {
        const e = byIndex[i];
        const committed = e.index <= st.commitIndex;
        const cls = (committed ? "committed" : "uncommitted") + (e.type === "config" ? " config" : "");
        const label = e.type === "noop" ? "·" : e.type === "config" ? "C" : (e.command?.key ?? "?");
        const tip = `index ${e.index} · term ${e.term} · ${e.type}` +
          (e.command ? ` · ${e.command.op} ${e.command.key}${e.command.value ? "=" + e.command.value : ""}` : "") +
          (committed ? " · COMMITTED" : " · not yet committed");
        const hue = (e.term * 67) % 360;
        html += `<td><div class="cell ${cls}" title="${tip}" style="background:hsl(${hue} 35% 16%)">${e.index}:${label}<br><span style="color:var(--dim);font-size:8px">t${e.term}</span></div></td>`;
      } else if (i <= st.logLastIndex) {
        // Present in the node's log but outside the traced tail window.
        html += `<td><div class="cell offtail" title="index ${i}: in ${id}'s log (outside the traced tail)">…</div></td>`;
      } else {
        html += `<td><div class="cell gap"></div></td>`;
      }
    }
    html += `<td class="meta">${down ? "DOWN" : `commit ${st.commitIndex} · applied ${st.lastApplied}`}</td></tr>`;

    // Leader's view of this follower: ▲ at matchIndex, ▸ at nextIndex.
    if (leaderId && id !== leaderId && (match[id] !== undefined || next[id] !== undefined)) {
      html += `<tr class="markrow"><td></td>`;
      for (let i = lo; i <= maxLast; i++) {
        let mark = "";
        if (match[id] === i) mark += `<div class="match-mark" title="leader's matchIndex for ${id} = ${i}">▲</div>`;
        if (next[id] === i && match[id] !== i) mark += `<div class="next-mark" title="leader's nextIndex for ${id} = ${i}">▸</div>`;
        html += `<td>${mark}</td>`;
      }
      html += `<td></td></tr>`;
    }
  }
  html += `</table>`;
  $("#logmatrix").innerHTML = html;
}

/* ── timeline (incremental: one <li> appended per event) ── */

const TIMELINE_DOM_CAP = 6000; // events[] keeps everything; the DOM doesn't

function appendTimelineRow(ev, idx) {
  const li = document.createElement("li");
  li.dataset.idx = idx;
  li.innerHTML =
    `<span class="seq">${ev.seq ?? idx}</span>` +
    `<span class="node-chip" style="background:${nodeColor(ev.node ?? "?")}">${ev.node ?? "?"}</span>` +
    `<span class="ev-name ev-${ev.event}">${ev.event}</span>` +
    `<span class="ev-msg">${escapeHtml(ev.msg ?? "")}</span>`;
  li.onclick = () => { setLive(false); cursor = idx; queueRender(); };
  li.style.display = matchesFilter(ev) ? "" : "none";

  const tl = $("#timeline");
  tl.appendChild(li);
  while (tl.children.length > TIMELINE_DOM_CAP) tl.removeChild(tl.firstChild);
  if (live) tl.scrollTop = tl.scrollHeight; // auto-follow
}

function matchesFilter(ev) {
  if (ev.node && nodeEnabled[ev.node] === false) return false;
  const cat = catOf[ev.event];
  if (cat && !catEnabled[cat]) return false;
  if (!filterText) return true;
  const hay = `${ev.node} ${ev.event} ${ev.msg} ${ev.file}`.toLowerCase();
  return filterText.split(/\s+/).every((t) => hay.includes(t));
}

function refilterTimeline() {
  for (const li of $("#timeline").children) {
    li.style.display = matchesFilter(events[li.dataset.idx]) ? "" : "none";
  }
}

function highlightTimelineSelection() {
  const tl = $("#timeline");
  tl.querySelector("li.selected")?.classList.remove("selected");
  const li = tl.querySelector(`li[data-idx="${cursor}"]`);
  if (li) {
    li.classList.add("selected");
    if (!live) li.scrollIntoView({ block: "nearest" });
  }
}

$("#filter").addEventListener("input", (e) => {
  filterText = e.target.value.trim().toLowerCase();
  refilterTimeline();
});

/* filter chips: nodes (created on first sighting) and categories */

function ensureNodeChip(id) {
  if (!id || id in nodeEnabled) return;
  nodeEnabled[id] = true;
  const chip = document.createElement("span");
  chip.className = "chip node on";
  chip.style.setProperty("--chipc", nodeColor(id));
  chip.style.color = nodeColor(id);
  chip.textContent = id;
  chip.onclick = () => {
    nodeEnabled[id] = !nodeEnabled[id];
    chip.classList.toggle("on", nodeEnabled[id]);
    chip.style.color = nodeEnabled[id] ? nodeColor(id) : "";
    refilterTimeline();
  };
  $("#node-chips").appendChild(chip);
}

for (const cat of Object.keys(CATEGORIES)) {
  const chip = document.createElement("span");
  chip.className = "chip" + (catEnabled[cat] ? " on" : "");
  chip.textContent = cat;
  chip.title = CATEGORIES[cat].join(", ");
  chip.onclick = () => {
    catEnabled[cat] = !catEnabled[cat];
    chip.classList.toggle("on", catEnabled[cat]);
    refilterTimeline();
  };
  $("#cat-chips").appendChild(chip);
}

/* ── event detail + inspector tabs ── */

function renderEventDetail() {
  const ev = events[cursor];
  const box = $("#event-detail");
  if (!ev) { box.innerHTML = ""; return; }
  const st = ev.state;
  box.innerHTML =
    `<span class="what">${ev.event}</span> on <b style="color:${nodeColor(ev.node)}">${ev.node}</b>` +
    (ev.file ? ` — <span class="where">${ev.file}:${ev.line}</span> in <span class="where">${ev.func}()</span>` : "") +
    `<span class="msg">${escapeHtml(ev.msg ?? "")}</span>` +
    (st ? `<span class="state-line">term=${st.term} role=${st.role} votedFor=${st.votedFor || "—"} ` +
          `commit=${st.commitIndex} applied=${st.lastApplied} log=[${st.logFirstIndex},${st.logLastIndex}]` +
          (st.snapshotLastIndex ? ` snapshot@${st.snapshotLastIndex}` : "") +
          (st.electionInMs >= 0 ? ` timeout-in=${st.electionInMs}ms` : "") +
          (st.blockedPeers?.length ? ` ✕blocked:${st.blockedPeers.join(",")}` : "") + `</span>`
        : "");
}

function renderInspector(nodes) {
  if (activeTab === "code") renderCode();
  else if (activeTab === "state") renderStateJSON();
  else renderKV(nodes);
}

document.querySelectorAll(".tab").forEach((t) => {
  t.onclick = () => {
    document.querySelectorAll(".tab").forEach((x) => x.classList.remove("active"));
    t.classList.add("active");
    activeTab = t.dataset.tab;
    $("#tab-code").hidden = activeTab !== "code";
    $("#tab-state").hidden = activeTab !== "state";
    $("#tab-kv").hidden = activeTab !== "kv";
    queueRender();
  };
});

/* — code tab: the real source with the executing line highlighted — */

async function renderCode() {
  const ev = events[cursor];
  if (!ev || !ev.file) return; // synthetic events (node_down) keep the last view
  $("#code-title").textContent = `${ev.file} — line ${ev.line}`;

  const lines = await loadSource(ev.file);
  const code = $("#code");
  if (!lines) { code.innerHTML = `<span class="dim">cannot load ${ev.file}</span>`; return; }

  const lang = ev.file.endsWith(".rs") ? "rust" : "go";
  let html = "";
  for (let i = 0; i < lines.length; i++) {
    const n = i + 1;
    const hot = n === ev.line ? " hot" : "";
    html += `<div class="line${hot}" data-ln="${n}"><span class="ln">${n}</span><span class="src">${highlightLine(lines[i], lang)}</span></div>`;
  }
  code.innerHTML = html;
  code.querySelector(".line.hot")?.scrollIntoView({ block: "center" });
}

function loadSource(file) {
  if (!(file in sourceCache)) {
    sourceCache[file] = fetch(`/source?file=${encodeURIComponent(file)}`)
      .then((r) => (r.ok ? r.text() : null))
      .then((t) => (t == null ? null : t.split("\n")))
      .catch(() => null);
  }
  return sourceCache[file];
}

/* A deliberately tiny syntax highlighter — comments, strings, keywords.
 * Good enough to make code readable; nowhere near a real parser. */
const KEYWORDS = {
  go: "func return if else for range switch case go defer select type struct interface map chan const var package import break continue default nil true false",
  rust: "fn let mut pub impl struct enum match if else for while loop return use mod trait self Self Some None Ok Err true false in ref move unsafe const static crate where break continue as dyn",
};
const kwRegex = {};
for (const [lang, words] of Object.entries(KEYWORDS)) {
  kwRegex[lang] = new RegExp(`\\b(${words.trim().split(/\s+/).join("|")})\\b`, "g");
}

function highlightLine(raw, lang) {
  let line = escapeHtml(raw);
  // Split off a trailing // comment (heuristic: ignores // inside strings,
  // which is rare enough in this codebase not to matter).
  let comment = "";
  const ci = line.indexOf("//");
  if (ci >= 0) { comment = `<span class="cmt">${line.slice(ci)}</span>`; line = line.slice(0, ci); }
  // Protect strings from keyword highlighting via placeholders.
  const strs = [];
  line = line.replace(/"[^"]*"/g, (m) => { strs.push(m); return `\x00${strs.length - 1}\x00`; });
  line = line.replace(kwRegex[lang], `<span class="kw">$1</span>`);
  line = line.replace(/\x00(\d+)\x00/g, (_, i) => `<span class="str">${strs[i]}</span>`);
  return line + comment;
}

/* — state tab: the full event as colorized JSON — */

function renderStateJSON() {
  const ev = events[cursor];
  if (!ev) return;
  const json = JSON.stringify(ev, null, 2);
  $("#statejson").innerHTML = escapeHtml(json)
    .replace(/(&quot;|")([^"]+)\1(?=:)/g, `<span class="k">"$2"</span>`)
    .replace(/: (".*?")([,\n])/g, `: <span class="s">$1</span>$2`)
    .replace(/: (-?\d+)([,\n])/g, `: <span class="n">$1</span>$2`);
}

/* — kv tab: every node's applied state machine, side by side —
 * The punchline of the whole algorithm: same log ⇒ same map. Rows where all
 * live nodes agree are ✓; a lagging node shows as a difference that heals
 * before your eyes once replication catches up. */
function renderKV(nodes) {
  const ids = Object.keys(nodes).sort();
  const liveIds = ids.filter((id) => !nodes[id].down && nodes[id].state);
  if (!liveIds.length) { $("#kvview").innerHTML = `<span class="dim">no live nodes</span>`; return; }

  const keys = new Set();
  for (const id of liveIds) for (const k of Object.keys(nodes[id].state.kv ?? {})) keys.add(k);

  let html = `<table><tr><th>key</th>`;
  for (const id of liveIds) html += `<th style="color:${nodeColor(id)}">${id}</th>`;
  html += `<th></th></tr>`;

  html += `<tr><td style="color:var(--dim)">applied↑</td>`;
  for (const id of liveIds) html += `<td>${nodes[id].state.lastApplied}</td>`;
  html += `<td></td></tr>`;

  for (const k of [...keys].sort()) {
    const vals = liveIds.map((id) => nodes[id].state.kv?.[k]);
    const allSame = vals.every((v) => v === vals[0]);
    html += `<tr><td>${escapeHtml(k)}</td>`;
    for (const v of vals) html += `<td>${v === undefined ? `<span class="dim" style="padding:0">—</span>` : escapeHtml(v)}</td>`;
    html += `<td class="${allSame ? "same" : "diff"}">${allSame ? "✓ agree" : "≠ converging…"}</td></tr>`;
  }
  if (!keys.size) html += `<tr><td colspan="${liveIds.length + 2}" class="dim" style="padding:8px">state machines are empty — put something!</td></tr>`;
  html += `</table>`;
  $("#kvview").innerHTML = html;
}

function escapeHtml(s) {
  return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

/* ────────────────────────── transport controls ────────────────────────── */

function setLive(v) {
  live = v;
  $("#btn-live").classList.toggle("active", v);
  if (v) {
    stopPlay();
    cursor = events.length - 1;
    const tl = $("#timeline");
    tl.scrollTop = tl.scrollHeight;
    queueRender();
  }
}

/* step honors the filters: it moves to the next/previous VISIBLE event, so
 * with rpc noise hidden you step story-beat to story-beat. */
function step(d) {
  setLive(false);
  let i = cursor;
  do { i += d; } while (i >= 0 && i < events.length && !matchesFilter(events[i]));
  if (i >= 0 && i < events.length) cursor = i;
  queueRender();
}

/* p/n: previous/next event of the SAME node — follow one node's story. */
function stepSameNode(d) {
  const ev = events[cursor];
  if (!ev) return;
  setLive(false);
  for (let i = cursor + d; i >= 0 && i < events.length; i += d) {
    if (events[i].node === ev.node) { cursor = i; break; }
  }
  queueRender();
}

function startPlay() {
  if (playTimer) return stopPlay();
  setLive(false);
  $("#btn-play").classList.add("active");
  $("#btn-play").textContent = "⏸";
  playTimer = setInterval(() => {
    if (cursor >= events.length - 1) return stopPlay(); // reached the present
    step(+1);
  }, 300); // ~3 events/sec: slow enough to read, fast enough to feel alive
}

function stopPlay() {
  clearInterval(playTimer);
  playTimer = null;
  $("#btn-play").classList.remove("active");
  $("#btn-play").textContent = "▶";
}

$("#btn-start").onclick = () => { setLive(false); cursor = 0; queueRender(); };
$("#btn-back").onclick = () => step(-1);
$("#btn-fwd").onclick = () => step(+1);
$("#btn-play").onclick = startPlay;
$("#btn-live").onclick = () => setLive(true);
$("#btn-prevsame").onclick = () => stepSameNode(-1);
$("#btn-nextsame").onclick = () => stepSameNode(+1);
$("#btn-help").onclick = () => { $("#help").hidden = !$("#help").hidden; };
$("#help").onclick = () => { $("#help").hidden = true; };

document.addEventListener("keydown", (e) => {
  if (e.target.tagName === "INPUT" || e.target.tagName === "SELECT") return;
  switch (e.key) {
    case "ArrowRight": case "j": step(+1); break;
    case "ArrowLeft": case "k": step(-1); break;
    case " ": e.preventDefault(); startPlay(); break;
    case "l": case "L": setLive(true); break;
    case "p": stepSameNode(-1); break;
    case "n": stepSameNode(+1); break;
    case "Home": setLive(false); cursor = 0; queueRender(); break;
    case "?": $("#help").hidden = !$("#help").hidden; break;
  }
});

setLive(true);

/* ────────────────────────── cluster controls ────────────────────────── */

function renderNodeSelect(nodes) {
  const sel = $("#ctl-node");
  const ids = Object.keys(nodes).sort();
  const current = sel.value;
  if (ids.join() === [...sel.options].map((o) => o.value).join()) return; // unchanged
  sel.innerHTML = ids.map((id) => `<option value="${id}">${id}</option>`).join("");
  if (ids.includes(current)) sel.value = current;
}

/* The click-to-partition builder: each click cycles a node through groups
 * 1 → 2 → 3 → 1. Apply sends the symmetric firewall rules. */
const partGroups = {}; // node id → 1|2|3

function renderPartitionChips(nodes) {
  const box = $("#part-chips");
  const ids = Object.keys(nodes).sort();
  if (ids.join() === [...box.children].map((c) => c.dataset.id).join()) {
    return; // same set; keep the user's group assignments
  }
  box.innerHTML = "";
  for (const id of ids) {
    partGroups[id] = partGroups[id] ?? 1;
    const chip = document.createElement("span");
    chip.className = `pchip g${partGroups[id]}`;
    chip.dataset.id = id;
    chip.textContent = id;
    chip.title = "click to cycle group 1 → 2 → 3";
    chip.onclick = () => {
      partGroups[id] = (partGroups[id] % 3) + 1;
      chip.className = `pchip g${partGroups[id]}`;
    };
    box.appendChild(chip);
  }
}

async function control(body) {
  const out = $("#ctl-output");
  out.className = "";
  out.textContent = "…";
  try {
    const r = await fetch("/control", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const j = await r.json();
    out.className = j.ok ? "ok" : "err";
    out.textContent = j.ok ? j.result : j.error;
    return j;
  } catch (err) {
    out.className = "err";
    out.textContent = String(err);
    return { ok: false };
  }
}

document.querySelectorAll("#controls button").forEach((btn) => {
  btn.onclick = async () => {
    const act = btn.dataset.act;
    switch (act) {
      case "submit": case "get": case "delete":
        control({ action: act, key: $("#ctl-key").value.trim(), value: $("#ctl-value").value });
        break;
      case "burst": {
        // Five sequential puts — watch the log matrix fill column by column.
        for (let i = 1; i <= 5; i++) {
          const r = await control({ action: "submit", key: `burst${i}`, value: String(Date.now() % 100000) });
          if (!r.ok) break;
        }
        break;
      }
      case "partition": {
        const groups = {};
        for (const [id, g] of Object.entries(partGroups)) (groups[g] ??= []).push(id);
        const list = Object.values(groups).filter((g) => g.length);
        if (list.length < 2) {
          $("#ctl-output").className = "err";
          $("#ctl-output").textContent = "assign nodes to at least two different groups first (click the node chips)";
          return;
        }
        control({ action: "partition", groups: list });
        break;
      }
      case "heal":
        for (const id of Object.keys(partGroups)) partGroups[id] = 1;
        document.querySelectorAll(".pchip").forEach((c) => (c.className = "pchip g1"));
        control({ action: "heal" });
        break;
      case "crash": case "snapshot":
        control({ action: act, node: $("#ctl-node").value });
        break;
    }
  };
});
