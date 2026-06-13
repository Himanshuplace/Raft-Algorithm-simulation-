// trace.rs — the node's "flight recorder", and the data feed for visualise/.
//
// Every interesting step in the algorithm calls rf.trace(...). Each call
// captures the SOURCE FILE AND LINE of the call site (via the file!()/line!()
// macros), a human explanation, and a full snapshot of the node's visible
// state. Events are streamed as NDJSON over one long-lived TCP connection to
// the visualizer (--trace-addr), which feeds the debugger-like web UI: click
// an event there and it highlights this exact line of this exact file.
//
// Design constraints that shaped this file (identical to go/raft/trace.go):
//   - trace() is called while holding the state lock, so it must NEVER block:
//     events go into a bounded channel and a separate writer thread does the
//     network I/O. If the buffer fills (visualizer too slow / not running),
//     events are dropped — tracing must never be able to deadlock Raft.
//   - Tracing is optional: with no --trace-addr every emit is a cheap no-op.
//
// Cross-language note: Go uses runtime.Caller(1) to grab the emit site at
// runtime. Rust has no stack-walking equivalent for this, so each call site
// passes its own file!()/line!()/function name THROUGH the `trace!` macro
// defined in raft.rs. The macro is what makes "every event records ITS OWN
// location" work — see the macro and its uses there.

use crate::messages::{ConfigMap, LogEntry};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Write;
use std::net::TcpStream;
use std::sync::mpsc::{sync_channel, SyncSender};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

// TraceRpc annotates an event that is about an RPC crossing the wire.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceRpc {
    pub dir: String,  // "send" | "recv" | "drop"
    pub peer: String, // the other endpoint
    #[serde(rename = "type")]
    pub typ: String, // RPC name, e.g. "AppendEntries"
}

// TraceState is the post-event snapshot of everything the UI draws per node.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceState {
    pub term: u64,
    pub role: String,
    #[serde(rename = "votedFor")]
    pub voted_for: String,
    #[serde(rename = "leaderHint")]
    pub leader_hint: String,
    #[serde(rename = "commitIndex")]
    pub commit_index: u64,
    #[serde(rename = "lastApplied")]
    pub last_applied: u64,
    #[serde(rename = "logFirstIndex")]
    pub log_first_index: u64,
    #[serde(rename = "logLastIndex")]
    pub log_last_index: u64,
    #[serde(rename = "snapshotLastIndex")]
    pub snapshot_last_index: u64,
    pub config: ConfigMap,
    #[serde(rename = "blockedPeers")]
    pub blocked_peers: Vec<String>,
    pub log: Vec<LogEntry>, // tail of the live log (≤ LOG_TAIL_LEN entries)

    // ── extra detail for the visual debugger ──
    // election_in_ms: how long until this node's election timer fires (ms).
    // -1 for leaders (their timer is moot). The UI draws it as a draining
    // ring around the node — you can literally watch a timeout approach.
    #[serde(rename = "electionInMs")]
    pub election_in_ms: i64,
    // match/next: the leader's per-peer replication bookkeeping (§5.3),
    // present only on leaders. This is what makes commitment visible: an
    // entry commits when a majority of match values reach its index.
    #[serde(rename = "match", skip_serializing_if = "Option::is_none")]
    pub match_index: Option<BTreeMap<String, u64>>,
    #[serde(rename = "next", skip_serializing_if = "Option::is_none")]
    pub next_index: Option<BTreeMap<String, u64>>,
    // kv: the applied state machine (capped — demos are small). Lets the
    // UI prove "same inputs, same order ⇒ same state" per node, live.
    pub kv: BTreeMap<String, String>,
}

// TraceEvent is one line of the NDJSON stream — see docs/protocol.md §9.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceEvent {
    pub ts: i64, // ms since epoch (sender's clock)
    pub node: String,
    pub addr: String,
    pub event: String,
    pub msg: String,
    pub file: String, // repo-relative, e.g. "rust/src/election.rs"
    pub line: u32,
    #[serde(rename = "func")]
    pub func: String,
    pub lang: String, // "rust" — the UI shows which implementation is running
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rpc: Option<TraceRpc>,
    pub state: TraceState,
}

// LOG_TAIL_LEN bounds how much of the log rides along in each event. Enough for
// the UI to draw meaningful per-node log diagrams, small enough to be cheap.
pub const LOG_TAIL_LEN: usize = 12;

// Tracer owns the connection to the visualizer. A None tracer ignores emits.
pub struct Tracer {
    // Serialized events awaiting the writer thread. SyncSender with a bounded
    // capacity gives Go's buffered-channel-with-drop semantics: try_send fails
    // instantly when full instead of blocking the algorithm.
    ch: SyncSender<Vec<u8>>,
}

impl Tracer {
    // new_tracer dials the visualizer. A failed dial only disables tracing — a
    // node must run identically whether or not anyone is watching it.
    pub fn new(trace_addr: &str) -> Option<Tracer> {
        if trace_addr.is_empty() {
            return None;
        }
        let stream = match TcpStream::connect(trace_addr) {
            Ok(s) => s,
            Err(e) => {
                eprintln!(
                    "trace: cannot reach visualizer at {} ({}) — tracing disabled",
                    trace_addr, e
                );
                return None;
            }
        };
        // Match Go's 2s dial timeout spirit; once connected we never block the
        // algorithm on this socket (the writer thread owns it).
        let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
        let (tx, rx) = sync_channel::<Vec<u8>>(4096);
        // The only thread that touches the socket.
        thread::spawn(move || {
            let mut conn = stream;
            for line in rx.iter() {
                if conn.write_all(&line).is_err() {
                    return; // visualizer went away; drain silently ever after
                }
            }
        });
        Some(Tracer { ch: tx })
    }

    // emit hands one serialized event to the writer, dropping it if the buffer
    // is full. Dropping is correct here: the trace is an observation aid and
    // must never apply backpressure to the algorithm it observes.
    pub fn emit(&self, line: Vec<u8>) {
        // try_send is the analog of Go's `select { case ch<-x: default: }`.
        let _ = self.ch.try_send(line);
    }
}

// now_millis is the sender's wall clock, milliseconds since the Unix epoch.
pub fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// repo_relative trims an absolute build path down to "rust/src/file.rs" so the
// visualizer can fetch the matching source no matter where the binary was
// compiled. With file!() the path is already crate-relative ("src/..."), so we
// prepend "rust/" to match the repo layout the protocol's §9 expects.
//
// Cross-language note: Go's runtime.Caller yields an absolute path, so its
// repoRelative searches for "/go/". Rust's file!() is already relative to the
// crate root, so the logic is simpler — we just normalize the prefix.
pub fn repo_relative(path: &str) -> String {
    if let Some(i) = path.find("rust/src/") {
        return path[i..].to_string();
    }
    if let Some(stripped) = path.strip_prefix("src/") {
        return format!("rust/src/{}", stripped);
    }
    if path.starts_with("rust/") {
        return path.to_string();
    }
    format!("rust/{}", path)
}
