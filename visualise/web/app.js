/* app.js — the Raft visual debugger.
 *
 * The mental model: the server streams an ordered list of trace EVENTS, each
 * one saying "node N executed source line L, here is its full state now".
 * That list is a complete recording of the cluster's life — so this UI is a
 * time machine, not a dashboard:
 *
 *   - the CURSOR selects one event; everything you see (cluster diagram,
 *     logs, code line) is reconstructed AS OF that event;
 *   - LIVE mode just keeps the cursor glued to the newest event;
 *   - step/play/back move the cursor without touching the cluster at all.
 *
 * Everything is derived from `events[]` — there is deliberately no other
 * state, which is itself a tiny lesson in replicated-log thinking: a log
 * plus a deterministic reducer gives you any past state for free.
 */

"use strict";

/* ────────────────────────── state ────────────────────────── */

const events = [];        // every event received, in seq order
let cursor = -1;          // index into events[] of the selected event
let live = true;          // cursor follows the stream?
let playTimer = null;     // auto-replay interval handle
let filterText = "";      // timeline filter
const sourceCache = {};   // file → Promise<string[]> of source lines
let renderQueued = false; // rAF coalescing for bursty streams

/* Stable node colors: hash the id onto a palette so n1 is always the same
 * shade in the timeline chips and the cluster diagram. */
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
  appendTimelineRow(ev, events.length - 1);

  if (ev.lang) $("#lang-badge").textContent = ev.lang === "go" ? "Go cluster" : ev.lang === "rust" ? "Rust cluster" : ev.lang;

  if (live) cursor = events.length - 1;
  queueRender();
};

/* ────────────────────────── derived cluster state ──────────────────────────
 *
 * Reduce events[0..cursor] into "what does each node look like right now".
 * A node is `down` after a node_down (the server synthesizes one when the
 * trace connection drops) until any newer event proves it back up.
 */
function clusterStateAt(idx) {
  const nodes = {}; // id → {state, down, lastSeq}
  for (let i = 0; i <= idx && i < events.length; i++) {
    const ev = events[i];
    if (!ev.node) continue;
    const n = nodes[ev.node] ?? (nodes[ev.node] = { state: null, down: false });
    if (ev.event === "node_down") {
      n.down = true;
    } else {
      n.down = false;
      if (ev.state) n.state = ev.state;
    }
  }
  return nodes;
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
  renderCluster(nodes);
  renderLogs(nodes);
  renderNodeSelect(nodes);
  renderEventDetail();
  renderCode();
}

/* ── the cluster diagram (SVG) ──
 * Nodes sit on a circle. Color = role, dashed = dead, red dashed chords =
 * partitions (firewall rules), one arrow = the RPC of the SELECTED event.
 */
function renderCluster(nodes) {
  const svg = $("#cluster");
  const ids = Object.keys(nodes).sort();
  const W = 460, H = 320, cx = W / 2, cy = H / 2 - 4, R = Math.min(W, H) / 2 - 58;

  const pos = {};
  ids.forEach((id, i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / Math.max(ids.length, 1);
    pos[id] = { x: cx + R * Math.cos(a), y: cy + R * Math.sin(a) };
  });

  let out = `<defs><marker id="arrowhead" markerWidth="7" markerHeight="7" refX="6" refY="3.5" orient="auto">
    <polygon points="0 0, 7 3.5, 0 7" fill="currentColor"/></marker></defs>`;

  // Partition chords first (under the nodes): draw one line per blocked pair.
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
    // send: node→peer. recv/drop: peer→node (the message came TO this node).
    const from = sel.rpc.dir === "send" ? sel.node : sel.rpc.peer;
    const to = sel.rpc.dir === "send" ? sel.rpc.peer : sel.node;
    const a = pos[from], b = pos[to];
    const mx = (a.x + b.x) / 2 + (a.y - b.y) * 0.18; // bow the curve outward
    const my = (a.y + b.y) / 2 + (b.x - a.x) * 0.18;
    out += `<path class="rpc-arrow ${sel.rpc.dir}" style="color:inherit" d="M ${a.x} ${a.y} Q ${mx} ${my} ${b.x} ${b.y}"/>`;
    out += `<text class="rpc-label" x="${mx}" y="${my - 4}">${sel.rpc.type}${sel.rpc.dir === "drop" ? " ✕" : ""}</text>`;
  }

  // The nodes themselves.
  for (const id of ids) {
    const { state: st, down } = nodes[id];
    const { x, y } = pos[id];
    const role = down ? "dead" : (st?.role ?? "follower");
    out += `<g>`;
    out += `<circle class="node-circle ${role}" cx="${x}" cy="${y}" r="26"/>`;
    if (role === "leader") out += `<text class="crown" x="${x}" y="${y - 31}">👑</text>`;
    out += `<text class="node-label" x="${x}" y="${y + 1}">${id}</text>`;
    out += `<text class="node-sub ${role}" x="${x}" y="${y + 13}">${down ? "DOWN" : "t" + (st?.term ?? "?")}</text>`;
    if (!down && st) {
      out += `<text class="node-sub" x="${x}" y="${y + 40}">${st.role} · commit ${st.commitIndex}</text>`;
      if (st.votedFor) out += `<text class="node-sub" x="${x}" y="${y + 51}">voted: ${st.votedFor}</text>`;
    }
    out += `</g>`;
  }

  svg.innerHTML = out;
}

/* ── per-node log diagram ──
 * One row per node: ⛁N marks the snapshot floor (everything ≤ N lives in
 * the snapshot), then one little box per live entry. Green outline =
 * committed; double border = a config entry; tooltip = the full entry.
 */
function renderLogs(nodes) {
  const ids = Object.keys(nodes).sort();
  let html = "";
  for (const id of ids) {
    const { state: st, down } = nodes[id];
    html += `<div class="log-row"><span class="who" style="color:${nodeColor(id)}">${id}</span>`;
    if (down) { html += `<span class="floor">— down —</span></div>`; continue; }
    if (!st) { html += `</div>`; continue; }
    if (st.snapshotLastIndex > 0) html += `<span class="floor" title="entries ≤ ${st.snapshotLastIndex} are compacted into the snapshot">⛁${st.snapshotLastIndex}</span>`;
    for (const e of st.log ?? []) {
      const committed = e.index <= st.commitIndex ? " committed" : "";
      const cfg = e.type === "config" ? " config" : "";
      const label = e.type === "noop" ? "·" : e.type === "config" ? "C" : (e.command?.key ?? "?");
      const tip = `index ${e.index} · term ${e.term} · ${e.type}` +
        (e.command ? ` · ${e.command.op} ${e.command.key}${e.command.value ? "=" + e.command.value : ""}` : "");
      // hue by term so divergent histories are visibly different colors
      const hue = (e.term * 67) % 360;
      html += `<span class="entry${committed}${cfg}" title="${tip}" style="background:hsl(${hue} 35% 16%)">${e.index}:${label}</span>`;
    }
    html += `</div>`;
  }
  $("#logs").innerHTML = html || `<span class="dim">waiting for trace events…</span>`;
}

/* ── timeline (incremental: one <li> appended per event) ── */

function appendTimelineRow(ev, idx) {
  const li = document.createElement("li");
  li.dataset.idx = idx;
  const msg = ev.msg ?? "";
  li.innerHTML =
    `<span class="seq">${ev.seq ?? idx}</span>` +
    `<span class="node-chip" style="background:${nodeColor(ev.node ?? "?")}">${ev.node ?? "?"}</span>` +
    `<span class="ev-name ev-${ev.event}">${ev.event}</span>` +
    `<span class="ev-msg">${escapeHtml(msg)}</span>`;
  li.onclick = () => { setLive(false); cursor = idx; queueRender(); };
  li.style.display = matchesFilter(ev) ? "" : "none";

  const tl = $("#timeline");
  tl.appendChild(li);
  if (live) tl.scrollTop = tl.scrollHeight; // auto-follow
}

function matchesFilter(ev) {
  if (!filterText) return true;
  const hay = `${ev.node} ${ev.event} ${ev.msg} ${ev.file}`.toLowerCase();
  return filterText.split(/\s+/).every((t) => hay.includes(t));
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
  for (const li of $("#timeline").children) {
    li.style.display = matchesFilter(events[li.dataset.idx]) ? "" : "none";
  }
});

/* ── event detail + code panel: the "debugger" view ── */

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
          (st.blockedPeers?.length ? ` ✕blocked:${st.blockedPeers.join(",")}` : "") + `</span>`
        : "");
}

async function renderCode() {
  const ev = events[cursor];
  if (!ev || !ev.file) return; // synthetic events (node_down) keep the last view
  $("#code-title").textContent = `${ev.file} — line ${ev.line}`;

  const lines = await loadSource(ev.file);
  const code = $("#code");
  if (!lines) { code.innerHTML = `<span class="dim">cannot load ${ev.file}</span>`; return; }

  // Render with the executing line highlighted. Comments get dimmed via a
  // cheap heuristic (good enough for //-style Go/Rust comments).
  let html = "";
  for (let i = 0; i < lines.length; i++) {
    const n = i + 1;
    const hot = n === ev.line ? " hot" : "";
    html += `<div class="line${hot}" data-ln="${n}"><span class="ln">${n}</span><span class="src">${dimComments(escapeHtml(lines[i]))}</span></div>`;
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

function dimComments(escapedLine) {
  const i = escapedLine.indexOf("//");
  if (i < 0) return escapedLine;
  return escapedLine.slice(0, i) + `<span class="cmt">` + escapedLine.slice(i) + `</span>`;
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

function step(d) {
  setLive(false);
  cursor = Math.max(0, Math.min(events.length - 1, cursor + d));
  queueRender();
}

function startPlay() {
  if (playTimer) return stopPlay();
  setLive(false);
  $("#btn-play").classList.add("active");
  $("#btn-play").textContent = "⏸";
  playTimer = setInterval(() => {
    if (cursor >= events.length - 1) return stopPlay(); // reached the present
    cursor++;
    queueRender();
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

document.addEventListener("keydown", (e) => {
  if (e.target.tagName === "INPUT" || e.target.tagName === "SELECT") return;
  switch (e.key) {
    case "ArrowRight": case "j": step(+1); break;
    case "ArrowLeft": case "k": step(-1); break;
    case " ": e.preventDefault(); startPlay(); break;
    case "l": case "L": setLive(true); break;
    case "Home": setLive(false); cursor = 0; queueRender(); break;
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
  } catch (err) {
    out.className = "err";
    out.textContent = String(err);
  }
}

document.querySelectorAll("#controls button").forEach((btn) => {
  btn.onclick = () => {
    const act = btn.dataset.act;
    switch (act) {
      case "submit": case "get": case "delete":
        control({ action: act, key: $("#ctl-key").value.trim(), value: $("#ctl-value").value });
        break;
      case "partition": {
        // "n1,n2 | n3,n4,n5" → [["n1","n2"],["n3","n4","n5"]]
        const groups = $("#ctl-partition").value.split("|")
          .map((g) => g.split(",").map((s) => s.trim()).filter(Boolean))
          .filter((g) => g.length);
        if (groups.length < 2) {
          $("#ctl-output").className = "err";
          $("#ctl-output").textContent = "need at least two groups, e.g.  n1,n2 | n3,n4,n5";
          return;
        }
        control({ action: "partition", groups });
        break;
      }
      case "heal":
        control({ action: "heal" });
        break;
      case "crash": case "snapshot":
        control({ action: act, node: $("#ctl-node").value });
        break;
    }
  };
});
