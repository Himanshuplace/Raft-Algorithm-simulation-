// raft.rs — the core Raft object: Figure 2's state, role transitions, the
// election ticker, the applier, and the client submit path.
//
// ─── The concurrency contract (read this before anything else) ──────────────
//
// One node runs these threads (mirroring the Go goroutine inventory):
//
//   ticker      — wakes every opts.tick_interval, starts elections on timeout
//   applier     — applies committed entries to the KV machine, answers clients
//   replicators — one per peer, leaders only (see replication.rs)
//   vote senders— short-lived, one per peer per election (see election.rs)
//   transport   — accept loop + one thread per inbound connection (server/transport)
//
// ALL shared state lives in RaftState, behind ONE Mutex (`inner`). The whole
// Raft object is shared as Arc<Raft>. The iron rule:
//
//   NEVER hold the state lock across network I/O.
//
// Every RPC-sending thread follows the same shape: lock → copy args → unlock →
// send (slow!) → lock → REVALIDATE (am I still leader? same term?) → act on
// reply. The revalidation step exists because the world may have moved on
// during the send: we might have been deposed, the log truncated, the peer
// removed. Forgetting it is the #1 source of Raft bugs.
//
// The one deliberate exception: persist_locked() does file I/O under the lock.
// Correctness demands state is durable BEFORE we answer an RPC (a node that
// votes, crashes, forgets, and votes again elects two leaders); doing it under
// the lock is the simplest way to guarantee ordering.
//
// ─── How "locked" methods are spelled in Rust ──────────────────────────────
//
// Go has methods like `becomeFollowerLocked` that assume rf.mu is held. Rust
// can't express "assume the lock is held" in a method on the same object that
// owns the Mutex, so the pattern here is:
//
//   - The caller holds a `MutexGuard<RaftState>` named `st`.
//   - "*_locked" helpers are methods on Raft taking `&self, st: &mut RaftState`.
//   - Dropping the guard at end of scope IS Go's `defer mu.Unlock()`.
//
// The `trace!` macro (below) captures file!()/line!() at each call site, the
// Rust stand-in for Go's runtime.Caller — so each event records its own line.

use crate::kv::KVStore;
use crate::log::RaftLog;
use crate::messages::*;
use crate::trace::{now_millis, repo_relative, TraceEvent, TraceRpc, TraceState, Tracer, LOG_TAIL_LEN};
use crate::transport::Transport;
use rand::Rng;
use std::collections::BTreeMap;
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

// Roles. Strings so they read nicely in JSON status and trace events.
pub const FOLLOWER: &str = "follower";
pub const CANDIDATE: &str = "candidate";
pub const LEADER: &str = "leader";

// Options are the timing/size knobs. Real-process clusters use the defaults;
// fake-transport unit tests shrink them to run fast.
#[derive(Clone)]
pub struct Options {
    pub election_timeout_min: Duration, // §5.2: randomized in [min,max) to break split votes
    pub election_timeout_max: Duration,
    pub heartbeat_interval: Duration, // must be << election_timeout_min (we use ~1/4)
    pub tick_interval: Duration,      // how often the ticker checks the election clock
    pub snapshot_threshold: usize,    // take a snapshot once the live log exceeds this many bytes
}

// default_options: election 400–800 ms vs 100 ms heartbeats gives a 4–8×
// safety margin, so a healthy leader is never falsely suspected even on a
// loaded laptop. The snapshot threshold is deliberately tiny so that demos
// actually exercise compaction.
pub fn default_options() -> Options {
    Options {
        election_timeout_min: Duration::from_millis(400),
        election_timeout_max: Duration::from_millis(800),
        heartbeat_interval: Duration::from_millis(100),
        tick_interval: Duration::from_millis(20),
        snapshot_threshold: 1024,
    }
}

// Config wires up one node.
pub struct Config {
    pub id: String,                    // "n1", "n2", ...
    pub addr: String,                  // our own listen address, advertised to peers
    pub peers: ConfigMap,              // BOOTSTRAP cluster config (id→addr); disk state overrides it
    pub data_dir: String,             // where raft-state.json / snapshot.json live
    pub transport: Arc<dyn Transport>,
    pub tracer: Option<Tracer>, // None = tracing off
    pub opts: Options,
    pub verbose: bool, // console narration to stderr (always on for real nodes)
}

// Waiter is a parked client request: the applier completes it when (if!) the
// entry at its index commits. expect_term detects the entry being overwritten
// by a different leader's entry at the same index.
//
// Cross-language note: Go uses a buffered chan ClientReply. We use a Sender on
// an mpsc channel — same "deliver once, never block the applier" property
// because the receiver side keeps the Receiver alive until it stops waiting.
pub struct Waiter {
    pub expect_term: u64,
    pub ch: Sender<ClientReply>,
}

// RaftState is everything guarded by the Mutex. Field groups mirror Figure 2.
pub struct RaftState {
    // ── Persistent state (Figure 2) — call persist_locked() after mutating ──
    pub current_term: u64,
    pub voted_for: String, // "" = none this term
    pub log: RaftLog,

    // ── Volatile state (all servers) ──
    pub commit_index: u64,
    pub last_applied: u64,
    pub role: String,
    pub leader_hint: String, // last known leader, handed to clients for redirects
    pub election_reset_at: Instant,
    pub election_timeout: Duration, // re-randomized at every reset (§5.2)

    // ── Volatile state (leaders, §5.3) — reinitialized on every election ──
    pub next_index: BTreeMap<String, u64>, // next entry to send to each peer
    pub match_index: BTreeMap<String, u64>, // highest entry known replicated on each peer
    pub noop_index: u64,                    // index of our own-term no-op (membership guard a)
    // Kick channels for replicator threads. Presence == "a live replicator for
    // this peer exists" (Go's replTrigger map plays the same double duty).
    pub repl_trigger: BTreeMap<String, Sender<()>>,

    // ── Membership ──
    pub config: ConfigMap,         // CURRENT cluster (latest config entry in log, or snapshot's, or bootstrap)
    pub config_index: u64,         // log index that config came from; ≤ commitIndex means "no change in flight"
    pub snapshot_config: ConfigMap, // config recorded in our snapshot (fallback after truncation)

    // ── Simulated firewall (admin-controlled partitions) ──
    pub blocked_peers: BTreeMap<String, bool>,

    // ── State machine ──
    pub kv: KVStore,

    // ── Client/membership requests waiting for commit ──
    pub waiters: BTreeMap<u64, Waiter>,
    pub config_waiters: BTreeMap<u64, Sender<MembershipReply>>,

    pub dead: bool, // set by kill(); every long-running loop checks it
}

// Raft is one consensus participant: immutable plumbing + the locked state +
// the Condvar the applier sleeps on. Shared as Arc<Raft>.
pub struct Raft {
    pub inner: Mutex<RaftState>,
    pub apply_cond: Condvar, // signaled when commit_index advances past last_applied

    // Identity & plumbing (immutable after new)
    pub id: String,
    pub addr: String,
    pub data_dir: String,
    pub opts: Options,
    pub transport: Arc<dyn Transport>,
    pub tracer: Option<Tracer>,
    pub verbose: bool,
}

// trace! is the Rust stand-in for Go's rf.trace(...) + runtime.Caller. It
// captures the CALL SITE's file!()/line!() (and a function-name hint) so each
// event records its own location, then forwards to emit_trace.
//
// Forms:
//   trace!(rf, st, "event", message)                 — no RPC annotation
//   trace!(rf, st, "event", message, Some(rpc))      — with RPC annotation
//
// `rf` is &Raft, `st` is &RaftState (the locked state, for the snapshot).
#[macro_export]
macro_rules! trace {
    ($rf:expr, $st:expr, $event:expr, $msg:expr) => {
        $crate::raft::emit_trace($rf, $st, $event, &$msg, None, file!(), line!(), "")
    };
    ($rf:expr, $st:expr, $event:expr, $msg:expr, $rpc:expr) => {
        $crate::raft::emit_trace($rf, $st, $event, &$msg, $rpc, file!(), line!(), "")
    };
}

// emit_trace does what go/raft/trace.go's trace() does: always narrate to
// stderr, and if a tracer is attached, build+send the full NDJSON event.
// MUST be called with the state lock held (it reads st to build the snapshot).
pub fn emit_trace(
    rf: &Raft,
    st: &RaftState,
    event: &str,
    msg: &str,
    rpc: Option<TraceRpc>,
    file: &str,
    line: u32,
    func: &str,
) {
    // Console narration is always on — running a node in a terminal IS a
    // simulation view, even without the web UI.
    if rf.verbose {
        eprintln!("[{}] {:<17} {}", rf.id, event, msg);
    }
    let tracer = match &rf.tracer {
        Some(t) => t,
        None => return,
    };

    let ev = TraceEvent {
        ts: now_millis(),
        node: rf.id.clone(),
        addr: rf.addr.clone(),
        event: event.to_string(),
        msg: msg.to_string(),
        file: repo_relative(file),
        line,
        func: func.to_string(),
        lang: "rust".to_string(),
        rpc,
        state: snapshot_state_locked(rf, st),
    };
    if let Ok(b) = serde_json::to_vec(&ev) {
        let mut line = b;
        line.push(b'\n');
        tracer.emit(line);
    }
}

// snapshot_state_locked copies the visible state for one TraceEvent (lock held).
fn snapshot_state_locked(_rf: &Raft, st: &RaftState) -> TraceState {
    let entries = &st.log.entries;
    let tail: Vec<LogEntry> = if entries.len() > LOG_TAIL_LEN {
        entries[entries.len() - LOG_TAIL_LEN..].to_vec()
    } else {
        entries.to_vec()
    };
    let blocked: Vec<String> = st.blocked_peers.keys().cloned().collect();

    // Election countdown (the UI's draining ring). Leaders report -1.
    // (Go computes time.Until(reset+timeout); saturating_duration_since is
    // the Instant-flavored equivalent that clamps at zero.)
    let election_in_ms = if st.role == LEADER {
        -1
    } else {
        let deadline = st.election_reset_at + st.election_timeout;
        deadline
            .saturating_duration_since(std::time::Instant::now())
            .as_millis() as i64
    };

    // Leader bookkeeping, only when we actually are one.
    let (match_index, next_index) = if st.role == LEADER {
        (Some(st.match_index.clone()), Some(st.next_index.clone()))
    } else {
        (None, None)
    };

    // The applied KV map, capped so a big store can't bloat every event.
    let mut kv = BTreeMap::new();
    for (k, v) in st.kv.data.iter() {
        if kv.len() >= 40 {
            kv.insert("…".to_string(), "(truncated)".to_string());
            break;
        }
        kv.insert(k.clone(), v.clone());
    }

    TraceState {
        term: st.current_term,
        role: st.role.clone(),
        voted_for: st.voted_for.clone(),
        leader_hint: st.leader_hint.clone(),
        commit_index: st.commit_index,
        last_applied: st.last_applied,
        log_first_index: st.log.first_index(),
        log_last_index: st.log.last_index(),
        snapshot_last_index: st.log.last_included_index,
        config: st.config.clone(),
        blocked_peers: blocked,
        log: tail,
        election_in_ms,
        match_index,
        next_index,
        kv,
    }
}

impl Raft {
    // new restores a node from disk (or bootstraps a fresh one) but does not
    // start any threads — call start() once the transport is listening.
    //
    // Restart sequence (order matters!):
    //  1. snapshot   → machine state, log boundary, membership at that point
    //  2. raft-state → term, vote, and the live log suffix
    //  3. last_applied = commit_index = snapshot boundary (committed-ness is NOT
    //     persisted; it is rediscovered from the next leader's AppendEntries,
    //     which is safe precisely because commitIndex only ever moves forward
    //     over entries that a majority already has)
    pub fn new(cfg: Config) -> Result<Arc<Raft>, String> {
        let mut config: ConfigMap = BTreeMap::new();
        for (id, addr) in &cfg.peers {
            config.insert(id.clone(), addr.clone());
        }
        let snapshot_config = config.clone();

        let st = RaftState {
            current_term: 0,
            voted_for: String::new(),
            log: RaftLog::new(),
            commit_index: 0,
            last_applied: 0,
            role: FOLLOWER.to_string(),
            leader_hint: String::new(),
            election_reset_at: Instant::now(),
            election_timeout: Duration::from_millis(0),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            noop_index: 0,
            repl_trigger: BTreeMap::new(),
            config,
            config_index: 0,
            snapshot_config,
            blocked_peers: BTreeMap::new(),
            kv: KVStore::new(),
            waiters: BTreeMap::new(),
            config_waiters: BTreeMap::new(),
            dead: false,
        };

        let rf = Arc::new(Raft {
            inner: Mutex::new(st),
            apply_cond: Condvar::new(),
            id: cfg.id,
            addr: cfg.addr,
            data_dir: cfg.data_dir,
            opts: cfg.opts,
            transport: cfg.transport,
            tracer: cfg.tracer,
            verbose: cfg.verbose,
        });

        {
            let mut st = rf.inner.lock().unwrap();
            rf.load_snapshot(&mut st)?; // step 1 (no-op if no snapshot file)
            rf.load_state(&mut st)?; // step 2 (no-op if no state file)
                                     // Step 3: everything in the snapshot is committed & applied.
            st.commit_index = st.log.last_included_index;
            st.last_applied = st.log.last_included_index;
            // The log may contain config entries newer than the snapshot's
            // config — membership takes effect at APPEND time, so honor the
            // newest one.
            rf.recompute_config_locked(&mut st);
            rf.reset_election_timer_locked(&mut st);
        }
        Ok(rf)
    }

    // start launches the long-running threads. Separate from new so tests and
    // main() can finish wiring (e.g. transport dispatch) first.
    pub fn start(self: &Arc<Self>) {
        {
            let st = self.inner.lock().unwrap();
            let msg = format!(
                "node up: term={} log=[{},{}] snapshot@{}",
                st.current_term,
                st.log.first_index(),
                st.log.last_index(),
                st.log.last_included_index
            );
            trace!(self.as_ref(), &st, "node_start", msg);
        }
        let me = Arc::clone(self);
        std::thread::spawn(move || me.ticker());
        let me = Arc::clone(self);
        std::thread::spawn(move || me.applier());
    }

    // kill stops the node (tests + clean shutdown). Threads notice `dead` at
    // their next wakeup; the Condvar is notified so nobody sleeps through it.
    pub fn kill(self: &Arc<Self>) {
        let mut st = self.inner.lock().unwrap();
        st.dead = true;
        self.apply_cond.notify_all();
        self.fail_all_waiters_locked(&mut st, STATUS_TIMEOUT);
        self.trigger_replication_locked(&mut st); // wake replicators so they observe dead and exit
    }

    // ───────────────────────────── Role transitions ─────────────────────────────
    //
    // All three run with the state lock held (a &mut RaftState in hand). They
    // are the ONLY places `role` changes, so the whole state machine of the
    // protocol is visible in three functions.

    // become_follower_locked is the §5.1 rule "if RPC term > currentTerm, update
    // currentTerm and convert to follower", and also plain step-down (same term,
    // e.g. candidate discovering a leader).
    pub fn become_follower_locked(&self, st: &mut RaftState, term: u64, leader_hint: &str) {
        let was_leader = st.role == LEADER;
        if term > st.current_term {
            st.current_term = term;
            st.voted_for = String::new(); // a new term means a fresh vote (§5.2)
            self.persist_locked(st);
        }
        st.role = FOLLOWER.to_string();
        if !leader_hint.is_empty() {
            st.leader_hint = leader_hint.to_string();
        }
        if was_leader {
            // Parked clients would otherwise wait forever: their entries may
            // never commit now. Fail fast — dedup makes their retries safe.
            self.fail_all_waiters_locked(st, STATUS_NOT_LEADER);
            self.trigger_replication_locked(st); // replicators see role!=Leader and exit
            let m = format!("stepped down from leader in term {}", st.current_term);
            trace!(self, st, "step_down", m);
        } else {
            let m = format!(
                "follower in term {} (leader hint: {})",
                st.current_term,
                or_none(&st.leader_hint)
            );
            trace!(self, st, "become_follower", m);
        }
        self.reset_election_timer_locked(st);
    }

    // become_leader_locked runs the §5.3 "when a leader first comes to power"
    // initialization, plus two things the paper's figure omits:
    //   - append a NO-OP in our own term. Until something from THIS term commits,
    //     the Figure 8 rule forbids committing anything at all, and membership
    //     changes are unsafe (dissertation §4). The no-op unblocks both, fast.
    //   - spin up one replicator thread per peer.
    pub fn become_leader_locked(self: &Arc<Self>, st: &mut RaftState) {
        st.role = LEADER.to_string();
        st.leader_hint = self.id.clone();

        // next_index starts optimistically at the end of OUR log; AppendEntries
        // consistency checks walk it back to wherever each follower really is.
        let last = st.log.last_index();
        let peers: Vec<String> = st.config.keys().cloned().collect();
        for peer in &peers {
            if peer == &self.id {
                continue;
            }
            st.next_index.insert(peer.clone(), last + 1);
            st.match_index.insert(peer.clone(), 0);
        }

        let term = st.current_term;
        let noop = st.log.append(LogEntry {
            index: 0,
            term,
            typ: ENTRY_NOOP.to_string(),
            command: None,
            config: None,
        });
        st.noop_index = noop.index;
        self.persist_locked(st);

        let m = format!(
            "WON election for term {}, appended no-op @{}",
            st.current_term, noop.index
        );
        trace!(self.as_ref(), st, "become_leader", m);

        for peer in &peers {
            if peer != &self.id {
                self.start_replicator_locked(st, peer);
            }
        }
        self.trigger_replication_locked(st);
        self.maybe_advance_commit_locked(st); // single-node cluster commits instantly
    }

    // ─────────────────────────────── The ticker ────────────────────────────────

    // ticker is the election clock: every tick_interval it checks whether we
    // have heard from a valid leader recently. The actual timeout is randomized
    // per reset (§5.2) so two nodes rarely time out together — and when they do
    // (split vote), the NEXT round's fresh randomness breaks the tie.
    fn ticker(self: Arc<Self>) {
        loop {
            std::thread::sleep(self.opts.tick_interval);
            let mut st = self.inner.lock().unwrap();
            if st.dead {
                return;
            }
            let in_cluster = st.config.contains_key(&self.id);
            if st.role != LEADER
                && in_cluster
                && st.election_reset_at.elapsed() >= st.election_timeout
            {
                let m = format!(
                    "no leader heard for {:?} — starting election",
                    st.election_timeout
                );
                trace!(self.as_ref(), &st, "election_timeout", m);
                self.start_election_locked(&mut st); // election.rs; sends RPCs WITHOUT the lock
            }
            // `st` (the MutexGuard) drops here — Go's deferred mu.Unlock().
        }
    }

    // reset_election_timer_locked restarts the clock with fresh randomness.
    // Called ONLY on the three events §5.2 allows: granting a vote, hearing from
    // the current leader (AppendEntries/InstallSnapshot), and starting an
    // election. Resetting anywhere else delays failure detection.
    pub fn reset_election_timer_locked(&self, st: &mut RaftState) {
        st.election_reset_at = Instant::now();
        let min = self.opts.election_timeout_min;
        let max = self.opts.election_timeout_max;
        let spread = max.as_nanos().saturating_sub(min.as_nanos()) as u64;
        let extra = if spread == 0 {
            0
        } else {
            rand::thread_rng().gen_range(0..spread)
        };
        st.election_timeout = min + Duration::from_nanos(extra);
    }

    // ─────────────────────────────── The applier ───────────────────────────────

    // applier is the bridge from "committed" to "visible": it sleeps until
    // commitIndex moves past lastApplied, applies entries IN ORDER to the KV
    // machine, answers any client parked on that index, and finally considers
    // taking a snapshot. It is the only writer of lastApplied and the only
    // caller of kv.apply — so the state machine itself needs no locking story.
    fn applier(self: Arc<Self>) {
        let mut st = self.inner.lock().unwrap();
        loop {
            while !st.dead && st.last_applied >= st.commit_index {
                // Condvar::wait releases the lock while parked and re-acquires
                // it on wakeup — exactly like sync.Cond.Wait.
                st = self.apply_cond.wait(st).unwrap();
            }
            if st.dead {
                return;
            }
            while st.last_applied < st.commit_index {
                let next = st.last_applied + 1;
                if next < st.log.first_index() {
                    // An InstallSnapshot moved the floor while we slept; the
                    // snapshot already contains the effects of these entries.
                    st.last_applied = st.log.last_included_index;
                    continue;
                }
                let e = st.log.entry_at(next);
                let mut reply = ClientReply::default();
                match e.typ.as_str() {
                    s if s == ENTRY_COMMAND => {
                        let cmd = e.command.as_ref().expect("command entry has command");
                        reply = st.kv.apply(cmd); // dedup lives inside apply
                        let m = format!("applied {}({}) @{}", cmd.op, cmd.key, e.index);
                        trace!(self.as_ref(), &st, "apply", m);
                    }
                    s if s == ENTRY_NOOP => {
                        let m = format!("applied no-op @{}", e.index);
                        trace!(self.as_ref(), &st, "apply", m);
                    }
                    s if s == ENTRY_CONFIG => {
                        // Membership took effect at APPEND time; commit just
                        // makes it permanent and lets the next change proceed
                        // (guard b).
                        let m = format!(
                            "config @{} committed: {}",
                            e.index,
                            cfg_string(e.config.as_ref().unwrap_or(&BTreeMap::new()))
                        );
                        trace!(self.as_ref(), &st, "apply", m);
                        if let Some(w) = st.config_waiters.remove(&e.index) {
                            let _ = w.send(MembershipReply {
                                status: STATUS_OK.to_string(),
                                ..Default::default()
                            });
                        }
                        // A leader that removed ITSELF keeps serving until the
                        // change commits (someone must replicate it!), then bows out.
                        if !st.config.contains_key(&self.id) && st.role == LEADER {
                            let m = "removed from cluster by committed config — stepping down";
                            trace!(self.as_ref(), &st, "step_down", m);
                            let term = st.current_term;
                            self.become_follower_locked(&mut st, term, "");
                        }
                    }
                    _ => {}
                }
                st.last_applied = next;

                if let Some(w) = st.waiters.remove(&next) {
                    if e.term == w.expect_term {
                        reply.leader_hint = st.leader_hint.clone();
                        let _ = w.ch.send(reply);
                    } else {
                        // Same index, different term: the client's entry was
                        // truncated and overwritten by another leader. Theirs
                        // did NOT happen — tell them to retry.
                        let _ = w.ch.send(ClientReply {
                            status: STATUS_NOT_LEADER.to_string(),
                            leader_hint: st.leader_hint.clone(),
                            ..Default::default()
                        });
                    }
                }
            }
            self.maybe_snapshot_locked(&mut st); // snapshot.rs: compact if the log got fat
        }
    }

    // ─────────────────────────── Client entry point ────────────────────────────

    // submit is what a leader does with a client command: append → replicate →
    // wait for the applier to report commitment. Returns immediately with
    // not_leader (+ a hint) when we are not the leader; the orchestrator's
    // client follows hints until it finds the real one.
    pub fn submit(self: &Arc<Self>, cmd: Command) -> ClientReply {
        let (tx, rx) = std::sync::mpsc::channel::<ClientReply>();
        let idx;
        {
            let mut st = self.inner.lock().unwrap();
            if st.dead {
                return ClientReply {
                    status: STATUS_TIMEOUT.to_string(),
                    ..Default::default()
                };
            }
            if st.role != LEADER {
                let hint = st.leader_hint.clone();
                return ClientReply {
                    status: STATUS_NOT_LEADER.to_string(),
                    leader_hint: hint,
                    ..Default::default()
                };
            }

            let term = st.current_term;
            let e = st.log.append(LogEntry {
                index: 0,
                term,
                typ: ENTRY_COMMAND.to_string(),
                command: Some(cmd.clone()),
                config: None,
            });
            self.persist_locked(&mut st);
            let m = format!(
                "{}({}) from {} appended @{}",
                cmd.op, cmd.key, cmd.client_id, e.index
            );
            trace!(self.as_ref(), &st, "client_request", m);

            idx = e.index;
            // The Sender is buffered-equivalent: the applier never blocks on a
            // gone client because send() to a dropped receiver just errors.
            st.waiters.insert(
                idx,
                Waiter {
                    expect_term: e.term,
                    ch: tx,
                },
            );
            self.trigger_replication_locked(&mut st);
            self.maybe_advance_commit_locked(&mut st); // single-node cluster: commit right now
        } // lock dropped before we wait — never block the cluster on one client

        match rx.recv_timeout(Duration::from_secs(5)) {
            Ok(r) => r,
            Err(_) => {
                let mut st = self.inner.lock().unwrap();
                st.waiters.remove(&idx);
                ClientReply {
                    status: STATUS_TIMEOUT.to_string(),
                    ..Default::default()
                }
            }
        }
    }

    // fail_all_waiters_locked answers every parked client with `status`. Used on
    // step-down and shutdown. Safe because retries are deduplicated.
    pub fn fail_all_waiters_locked(&self, st: &mut RaftState, status: &str) {
        let hint = st.leader_hint.clone();
        let idxs: Vec<u64> = st.waiters.keys().cloned().collect();
        for idx in idxs {
            if let Some(w) = st.waiters.remove(&idx) {
                let _ = w.ch.send(ClientReply {
                    status: status.to_string(),
                    leader_hint: hint.clone(),
                    ..Default::default()
                });
            }
        }
        let cidxs: Vec<u64> = st.config_waiters.keys().cloned().collect();
        for idx in cidxs {
            if let Some(ch) = st.config_waiters.remove(&idx) {
                let _ = ch.send(MembershipReply {
                    status: status.to_string(),
                    leader_hint: hint.clone(),
                    ..Default::default()
                });
            }
        }
    }

    // ───────────────────────────────── Status ──────────────────────────────────

    // status snapshots everything the REPL's `status` table and the visualizer's
    // GetStatus poller want to show.
    pub fn status(&self) -> StatusReply {
        let st = self.inner.lock().unwrap();
        let blocked: Vec<String> = st.blocked_peers.keys().cloned().collect();
        StatusReply {
            id: self.id.clone(),
            addr: self.addr.clone(),
            term: st.current_term,
            role: st.role.clone(),
            leader_hint: st.leader_hint.clone(),
            voted_for: st.voted_for.clone(),
            commit_index: st.commit_index,
            last_applied: st.last_applied,
            log_first_index: st.log.first_index(),
            log_last_index: st.log.last_index(),
            snapshot_last_index: st.log.last_included_index,
            snapshot_last_term: st.log.last_included_term,
            config: st.config.clone(),
            blocked_peers: blocked,
        }
    }

    // set_blocked_peers replaces the firewall set — the partition mechanism.
    // Outbound RPCs to blocked peers are dropped in send_rpc (election.rs);
    // inbound envelopes from them are dropped in server.rs's dispatch.
    pub fn set_blocked_peers(&self, peers: Vec<String>) -> Vec<String> {
        let mut st = self.inner.lock().unwrap();
        st.blocked_peers = BTreeMap::new();
        for p in &peers {
            st.blocked_peers.insert(p.clone(), true);
        }
        let m = format!("firewall now blocking {}", or_none(&join_strings(&peers)));
        trace!(self, &st, "config_change", m);
        peers
    }

    // is_dead is a tiny helper used by server.rs's dead-check (Go reads rf.dead
    // under the lock directly; we wrap it for the dispatch path).
    pub fn is_dead(&self) -> bool {
        self.inner.lock().unwrap().dead
    }
}

// ────────────────────────────── tiny helpers ───────────────────────────────
// (Go has itoa/orNone/joinStrings/cfgString as package helpers; in Rust most of
// the itoa work is just format!, so we keep only the genuinely shared ones.)

pub fn or_none(s: &str) -> String {
    if s.is_empty() {
        "(none)".to_string()
    } else {
        s.to_string()
    }
}

pub fn join_strings(ss: &[String]) -> String {
    ss.join(",")
}

pub fn cfg_string(cfg: &ConfigMap) -> String {
    let ids: Vec<String> = cfg.keys().cloned().collect();
    format!("{{{}}}", ids.join(","))
}

// min_u64 / max_u64 mirror Go's helpers in replication.go (Rust's std has
// std::cmp::{min,max} but the named helpers keep the ported call sites verbatim).
pub fn min_u64(a: u64, b: u64) -> u64 {
    if a < b {
        a
    } else {
        b
    }
}

pub fn max_u64(a: u64, b: u64) -> u64 {
    if a > b {
        a
    } else {
        b
    }
}

// Re-export the lock-guard alias so sibling modules can name it succinctly.
pub type StateGuard<'a> = MutexGuard<'a, RaftState>;

// Receiver alias kept for replicator wiring readability in replication.rs.
pub type KickRx = Receiver<()>;
