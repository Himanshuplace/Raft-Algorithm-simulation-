// replication.rs — log replication (§5.3): the leader's per-peer replicator
// threads, the follower's AppendEntries handler, conflict fast-backoff, and the
// commit rule (including the famous Figure 8 restriction).
//
// Data flow, end to end:
//
//   client → submit() appends locally → trigger_replication wakes replicators
//   → each replicator sends AppendEntries with everything from next_index on
//   → follower checks Log Matching, appends, persists, replies success
//   → leader advances match_index → maybe_advance_commit finds a majority match
//   → commit_index moves → apply_cond wakes the applier → KV apply → client reply

use crate::messages::*;
use crate::raft::{max_u64, min_u64, KickRx, Raft, RaftState, LEADER};
use crate::trace::TraceRpc;
use crate::trace;
use std::sync::mpsc::{sync_channel, RecvTimeoutError};
use std::sync::Arc;

impl Raft {
    // ─────────────────────────── Leader side ───────────────────────────

    // start_replicator_locked launches the dedicated thread that keeps ONE peer
    // caught up. One thread per peer means a slow peer never delays a fast one.
    // Idempotent: a live replicator for this peer is left alone (its trigger
    // channel still being registered in repl_trigger is the liveness signal).
    pub fn start_replicator_locked(self: &Arc<Self>, st: &mut RaftState, peer: &str) {
        if st.repl_trigger.contains_key(peer) {
            return;
        }
        // Capacity 1: a kick while already kicked is a no-op (Go: buffered chan
        // of cap 1 + non-blocking send). sync_channel(1) gives the same shape;
        // try_send fails when the single slot is full.
        let (tx, rx) = sync_channel::<()>(1);
        // Stash a plain Sender-like handle. We wrap the SyncSender's try_send in
        // trigger_replication_locked. To keep one type in the map we adapt via a
        // forwarding std mpsc; simplest is to store the SyncSender directly, so
        // we change the map's value type accordingly in raft.rs is mpsc::Sender.
        // Here we bridge: spawn a relay is overkill — instead store the SyncSender
        // by converting through a channel pair is unnecessary. We keep an
        // mpsc::Sender in the map, so create that and forward.
        //
        // Cross-language note: Go stores `chan struct{}`. Rust's std has two
        // channel flavors; we want non-blocking try_send with a 1-slot buffer,
        // which is sync_channel(1). We store its Sender clone in the map.
        let (relay_tx, relay_rx) = std::sync::mpsc::channel::<()>();
        st.repl_trigger.insert(peer.to_string(), relay_tx);
        // Relay thread translates the unbounded relay into the 1-slot kick,
        // preserving "one pending kick is enough". This keeps the map's value a
        // simple mpsc::Sender while the replicator waits on a bounded receiver.
        std::thread::spawn(move || {
            for _ in relay_rx.iter() {
                let _ = tx.try_send(());
            }
        });

        let rf = Arc::clone(self);
        let peer = peer.to_string();
        std::thread::spawn(move || rf.replicator(peer, rx));
    }

    // trigger_replication_locked kicks every replicator NOW (non-blocking) —
    // called when new entries are appended or leadership changes. Without a kick
    // a new entry would wait up to a full heartbeat interval to start replicating.
    pub fn trigger_replication_locked(&self, st: &mut RaftState) {
        for ch in st.repl_trigger.values() {
            // send on an unbounded channel "never blocks"; the relay collapses
            // bursts into the replicator's single pending kick.
            let _ = ch.send(());
        }
    }

    // replicator is the per-peer send loop. Each iteration sends at most one RPC
    // (AppendEntries or InstallSnapshot), then sleeps until kicked or until the
    // heartbeat interval forces a send anyway — an empty AppendEntries IS the
    // heartbeat; there is no separate heartbeat code path.
    fn replicator(self: Arc<Self>, peer: String, kick: KickRx) {
        loop {
            let addr;
            let take_snapshot;
            {
                let mut st = self.inner.lock().unwrap();
                let peer_still_in = st.config.contains_key(&peer);
                if st.dead || st.role != LEADER || !peer_still_in {
                    // Deregister: lets a future become_leader start a fresh one.
                    st.repl_trigger.remove(&peer);
                    return;
                }
                addr = st.config.get(&peer).cloned().unwrap_or_default();
                take_snapshot =
                    st.next_index.get(&peer).copied().unwrap_or(0) <= st.log.last_included_index;
                // guard drops here, before any network I/O below
            }

            if take_snapshot {
                // The entries this peer needs are compacted away — the log can
                // no longer help; only a full snapshot can (§7).
                self.send_snapshot_to(&peer, &addr); // snapshot.rs
            } else {
                self.send_append_to(&peer, &addr);
            }

            // Wait until kicked (new entries / leadership change / shutdown) or
            // until the heartbeat deadline. recv_timeout is the closest mirror
            // of Go's `select { case <-trigger: case <-time.After(hb): }`.
            match kick.recv_timeout(self.opts.heartbeat_interval) {
                Ok(_) => {}                              // kicked
                Err(RecvTimeoutError::Timeout) => {}     // heartbeat deadline
                Err(RecvTimeoutError::Disconnected) => return, // relay gone
            }
        }
    }

    // send_append_to builds and sends one AppendEntries to one peer, then
    // processes the reply. Demonstrates the lock discipline in its purest form:
    // lock(copy args) → unlock → send → lock(REVALIDATE, act) → unlock.
    fn send_append_to(self: &Arc<Self>, peer: &str, addr: &str) {
        let term;
        let args: AppendEntriesArgs;
        {
            let st = self.inner.lock().unwrap();
            if st.role != LEADER || st.dead {
                return;
            }
            term = st.current_term;
            let next = st.next_index.get(peer).copied().unwrap_or(1);
            let prev_index = next - 1;
            let prev_term = match st.log.term_at(prev_index) {
                Some(t) => t,
                None => {
                    // prevIndex was compacted between our caller's check and now;
                    // the next replicator iteration will take the snapshot path.
                    return;
                }
            };
            args = AppendEntriesArgs {
                term,
                leader_id: self.id.clone(),
                prev_log_index: prev_index,
                prev_log_term: prev_term,
                entries: st.log.slice_from(next), // clones; safe to use unlocked
                leader_commit: st.commit_index,
            };
        }

        let reply: AppendEntriesReply =
            match self.send_rpc(peer, addr, MSG_APPEND_ENTRIES, &args) {
                Some(r) => r,
                None => return, // silence — the heartbeat timer retries for us
            };

        let mut st = self.inner.lock().unwrap();

        // ── REVALIDATE ──
        if reply.term > st.current_term {
            self.become_follower_locked(&mut st, reply.term, ""); // we are yesterday's leader
            return;
        }
        if st.role != LEADER || st.current_term != term {
            return; // stale reply from a previous reign; meaningless now
        }

        if reply.success {
            // Compute from the ARGS we actually sent, never from current state:
            // the log may have grown since, and this reply says nothing about
            // entries we did not send.
            let new_match = args.prev_log_index + args.entries.len() as u64;
            let cur = st.match_index.get(peer).copied().unwrap_or(0);
            if new_match > cur {
                // out-of-order replies must not regress it
                st.match_index.insert(peer.to_string(), new_match);
            }
            st.next_index.insert(peer.to_string(), new_match + 1);
            if !args.entries.is_empty() {
                let m = format!(
                    "{} accepted {} entries, match={}",
                    peer,
                    args.entries.len(),
                    new_match
                );
                trace!(
                    self.as_ref(),
                    &st,
                    "append_ok",
                    m,
                    Some(TraceRpc {
                        dir: "recv".to_string(),
                        peer: peer.to_string(),
                        typ: MSG_APPEND_ENTRIES.to_string(),
                    })
                );
            }
            self.maybe_advance_commit_locked(&mut st);
            return;
        }

        // Rejected: the Log Matching check failed at prevIndex. Walk next_index
        // back using the follower's conflict hints (end of §5.3) — skipping a
        // whole term per round-trip instead of one entry:
        if reply.conflict_term == 0 {
            // Follower's log is simply too short; jump to its end.
            st.next_index
                .insert(peer.to_string(), max_u64(1, reply.conflict_index));
        } else if let Some(last) = st.log.last_index_of_term(reply.conflict_term) {
            // We DO have entries of the conflicting term: they agree up to our
            // last entry of that term; try just after it.
            st.next_index.insert(peer.to_string(), last + 1);
        } else {
            // We have nothing of that term: the follower's whole run of that
            // term is wrong; skip it all.
            st.next_index
                .insert(peer.to_string(), max_u64(1, reply.conflict_index));
        }
        let backoff = st.next_index.get(peer).copied().unwrap_or(1);
        let m = format!(
            "{} rejected @prev={}; backing off nextIndex to {}",
            peer, args.prev_log_index, backoff
        );
        trace!(
            self.as_ref(),
            &st,
            "append_reject",
            m,
            Some(TraceRpc {
                dir: "recv".to_string(),
                peer: peer.to_string(),
                typ: MSG_APPEND_ENTRIES.to_string(),
            })
        );
        self.trigger_replication_locked(&mut st); // retry immediately, don't wait a heartbeat
    }

    // maybe_advance_commit_locked is the commit rule (§5.3 + §5.4.2). An entry N
    // is committed when a majority of the CURRENT config stores it — with the
    // crucial Figure 8 restriction: the leader only counts replicas for entries
    // of ITS OWN term. Older-term entries become committed implicitly, shielded
    // by an own-term entry above them (that is what the no-op is for).
    pub fn maybe_advance_commit_locked(&self, st: &mut RaftState) {
        if st.role != LEADER {
            return;
        }
        let majority = st.config.len() / 2 + 1;

        let mut n = st.log.last_index();
        while n > st.commit_index {
            match st.log.term_at(n) {
                Some(t) if t == st.current_term => {}
                _ => {
                    // Figure 8: an old-term entry on a majority can STILL be
                    // overwritten by a new leader. Counting it would un-commit
                    // data. Everything below n is older still — stop scanning.
                    break;
                }
            }
            let mut count = 0usize;
            if st.config.contains_key(&self.id) {
                count = 1; // our own log always "matches" itself
            }
            for (peer, _) in st.config.iter() {
                if peer != &self.id && st.match_index.get(peer).copied().unwrap_or(0) >= n {
                    count += 1;
                }
            }
            if count >= majority {
                st.commit_index = n;
                let m = format!(
                    "commitIndex → {} ({}/{} replicas)",
                    n,
                    count,
                    st.config.len()
                );
                trace!(self, st, "commit_advance", m);
                self.apply_cond.notify_one(); // wake the applier
                self.trigger_replication_locked(st); // followers learn commitIndex via next AppendEntries
                return;
            }
            n -= 1;
        }
    }

    // ─────────────────────────── Follower side ───────────────────────────

    // handle_append_entries is the receiver implementation from Figure 2, plus
    // the conflict-hint computation. This single handler serves both heartbeats
    // and real replication — an empty entries just means "nothing new, but check
    // consistency and advance your commitIndex".
    pub fn handle_append_entries(self: &Arc<Self>, args: &AppendEntriesArgs) -> AppendEntriesReply {
        let mut st = self.inner.lock().unwrap();
        if st.dead {
            return AppendEntriesReply {
                term: st.current_term,
                success: false,
                ..Default::default()
            };
        }

        // 1. Stale leader from an old term: reject; our term teaches it to retire.
        if args.term < st.current_term {
            let m = format!(
                "rejected AppendEntries from stale leader {} (term {} < {})",
                args.leader_id, args.term, st.current_term
            );
            trace!(
                self,
                &st,
                "append_reject",
                m,
                Some(TraceRpc {
                    dir: "recv".to_string(),
                    peer: args.leader_id.clone(),
                    typ: MSG_APPEND_ENTRIES.to_string(),
                })
            );
            return AppendEntriesReply {
                term: st.current_term,
                success: false,
                ..Default::default()
            };
        }

        // A valid AppendEntries means args.leader_id won term args.term. Whatever
        // we were (candidate of the same term, leader of an older one): follow.
        // Election Safety guarantees we can't be leader of args.term ourselves.
        if args.term > st.current_term || st.role != crate::raft::FOLLOWER {
            self.become_follower_locked(&mut st, args.term, &args.leader_id);
        }
        st.leader_hint = args.leader_id.clone();
        self.reset_election_timer_locked(&mut st); // heard from the legitimate leader = timer reset

        // 2. Log Matching check: do we hold the entry just before the new ones,
        // with the right term? This single check inductively guarantees our
        // whole prefix matches the leader's (§5.3, Log Matching Property).
        let prev_term_opt = st.log.term_at(args.prev_log_index);
        if args.prev_log_index > st.log.last_index() {
            // Our log is too short to even check. Hint: "start at my end".
            let ci = st.log.last_index() + 1;
            let m = format!(
                "log too short for prev={} (mine ends @{})",
                args.prev_log_index,
                st.log.last_index()
            );
            trace!(
                self,
                &st,
                "append_reject",
                m,
                Some(TraceRpc {
                    dir: "recv".to_string(),
                    peer: args.leader_id.clone(),
                    typ: MSG_APPEND_ENTRIES.to_string(),
                })
            );
            return AppendEntriesReply {
                term: st.current_term,
                success: false,
                conflict_index: ci,
                conflict_term: 0,
            };
        }
        if let Some(prev_term) = prev_term_opt {
            if prev_term != args.prev_log_term {
                // We HAVE index prevLogIndex but from the wrong term —
                // divergence. Hint at the first index of our wrong term so the
                // leader can leap over the entire run of it.
                let ci = st.log.first_index_of_term(prev_term).unwrap_or(0);
                let m = format!(
                    "term mismatch @{}: mine t{} vs leader t{}",
                    args.prev_log_index, prev_term, args.prev_log_term
                );
                trace!(
                    self,
                    &st,
                    "append_reject",
                    m,
                    Some(TraceRpc {
                        dir: "recv".to_string(),
                        peer: args.leader_id.clone(),
                        typ: MSG_APPEND_ENTRIES.to_string(),
                    })
                );
                return AppendEntriesReply {
                    term: st.current_term,
                    success: false,
                    conflict_index: ci,
                    conflict_term: prev_term,
                };
            }
        }
        // If prev_term_opt is None here, prevLogIndex sits below our snapshot:
        // those entries are committed and immutable, so they trivially match.
        // (Possible after a leader retries an old send across our
        // InstallSnapshot.) Entries below the boundary are skipped by the loop
        // below.

        // 3+4. Walk the incoming entries: skip what we already have, truncate at
        // the first real conflict, append the rest. NOTE we must NOT blindly
        // truncate at prevLogIndex+1 — a stale duplicated AppendEntries must not
        // chop off newer entries we already acknowledged to this same leader
        // ("if an existing entry conflicts" is conditional for a reason).
        let mut appended = 0usize;
        for e in &args.entries {
            if e.index <= st.log.last_included_index {
                continue; // already folded into our snapshot
            }
            if e.index <= st.log.last_index() {
                let ours = st.log.term_at(e.index).unwrap_or(0);
                if ours == e.term {
                    continue; // already have exactly this entry
                }
                // Conflict: ours is from a dead branch. Everything from here on
                // was never committed (committed entries can't conflict — Leader
                // Completeness), so deleting it loses nothing durable.
                let m = format!(
                    "truncating my log from {} (my t{} ≠ leader t{})",
                    e.index, ours, e.term
                );
                trace!(self, &st, "log_truncate", m);
                st.log.truncate_from(e.index);
                self.recompute_config_locked(&mut st); // a config entry may have been truncated!
            }
            st.log.entries.push(e.clone());
            appended += 1;
            if e.typ == ENTRY_CONFIG {
                // Membership takes effect at APPEND, not commit (dissertation §4.1).
                self.set_config_locked(&mut st, e);
            }
        }
        if appended > 0 {
            self.persist_locked(&mut st); // durable before we acknowledge — the ack is a promise
            let m = format!(
                "appended {} entries from {}, log now ends @{}",
                appended,
                args.leader_id,
                st.log.last_index()
            );
            trace!(self, &st, "log_append", m);
        }

        // 5. Adopt the leader's commitIndex — capped by what we actually hold
        // (we may have received an old prefix of a longer log).
        if args.leader_commit > st.commit_index {
            let last_new = args.prev_log_index + args.entries.len() as u64;
            st.commit_index = min_u64(args.leader_commit, max_u64(last_new, st.commit_index));
            let m = format!(
                "follower commitIndex → {} (leaderCommit={})",
                st.commit_index, args.leader_commit
            );
            trace!(self, &st, "commit_advance", m);
            self.apply_cond.notify_one();
        }

        AppendEntriesReply {
            term: st.current_term,
            success: true,
            ..Default::default()
        }
    }
}
