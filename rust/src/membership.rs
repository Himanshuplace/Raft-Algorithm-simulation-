// membership.rs — cluster membership changes (dissertation chapter 4),
// single-server style: one AddServer or RemoveServer at a time.
//
// Why one at a time? Because any single-server change keeps the old and new
// majorities OVERLAPPING (e.g. 3-of-5 and 3-of-4 must share a node), so no
// moment exists where two disjoint majorities could elect two leaders. Move
// by more than one server and that guarantee evaporates — that is the case
// needing the paper's heavyweight joint-consensus machinery, which most real
// systems (and we) skip.
//
// Two safety guards, both REQUIRED (the second is the fix for the bug found
// in the original single-server algorithm in 2015):
//
//   guard a: the leader must have committed an entry in ITS OWN term (our
//            no-op) before any config change. A new leader might otherwise
//            build a config change on top of entries that later vanish.
//   guard b: the previous config entry must be COMMITTED before the next
//            change starts. Two in-flight changes can otherwise recreate the
//            disjoint-majority disaster that one-at-a-time was meant to kill.
//
// And the rule that surprises everyone: a config entry takes effect when
// APPENDED, not when committed. Waiting for commit would be circular — the
// new config is what defines the majority that commits it.

use crate::messages::*;
use crate::raft::{cfg_string, Raft, RaftState, LEADER};
use crate::trace;
use std::sync::Arc;
use std::time::Duration;

impl Raft {
    // set_config_locked makes an appended config entry the active configuration.
    // Called from both the leader (propose_config_change) and followers
    // (handle_append_entries) the moment the entry enters the log.
    pub fn set_config_locked(self: &Arc<Self>, st: &mut RaftState, e: &LogEntry) {
        st.config = e.config.clone().unwrap_or_default();
        st.config_index = e.index;
        let m = format!("config @{} now active: {}", e.index, cfg_string(&st.config));
        trace!(self.as_ref(), st, "config_change", m);

        if st.role == LEADER {
            // New peers need replicators (and progress tracking) immediately —
            // the config entry itself must replicate to them.
            let last = st.log.last_index();
            let peers: Vec<String> = st.config.keys().cloned().collect();
            for peer in &peers {
                if peer == &self.id {
                    continue;
                }
                if !st.next_index.contains_key(peer) {
                    st.next_index.insert(peer.clone(), last + 1);
                    st.match_index.insert(peer.clone(), 0);
                }
                self.start_replicator_locked(st, peer);
            }
            // Removed peers: their replicators notice the config and exit on
            // their own (replication.rs); no bookkeeping needed here.
            self.trigger_replication_locked(st);
            // The majority may have SHRUNK (server removed) — entries that were
            // one ack short may be committed under the new arithmetic right now.
            self.maybe_advance_commit_locked(st);
        }
    }

    // recompute_config_locked rebuilds the active config after log truncation:
    // the truncated suffix may have contained the very config entry we were
    // using. Authority order: newest surviving config entry in the log, else the
    // snapshot's config, else the bootstrap config (which snapshot_config is
    // initialized to).
    pub fn recompute_config_locked(self: &Arc<Self>, st: &mut RaftState) {
        if let Some(e) = st.log.last_config_entry() {
            self.set_config_locked(st, &e);
            return;
        }
        st.config = st.snapshot_config.clone();
        // Anything at/below the snapshot boundary is committed by definition,
        // so this config is never "in flight" — guard b sees it as settled.
        st.config_index = st.log.last_included_index;
    }

    // add_server / remove_server are the admin entry points (server.rs routes
    // the RPCs here). Both reduce to "propose a complete new membership map".

    pub fn add_server(self: &Arc<Self>, id: &str, addr: &str) -> MembershipReply {
        let id = id.to_string();
        let addr = addr.to_string();
        self.propose_config_change(move |cfg| {
            if let Some(existing) = cfg.get(&id) {
                if existing == &addr {
                    return (format!("server {} already in cluster", id), false);
                }
            }
            cfg.insert(id.clone(), addr.clone());
            (String::new(), true)
        })
    }

    pub fn remove_server(self: &Arc<Self>, id: &str) -> MembershipReply {
        let id = id.to_string();
        self.propose_config_change(move |cfg| {
            if !cfg.contains_key(&id) {
                return (format!("server {} not in cluster", id), false);
            }
            if cfg.len() == 1 {
                return ("refusing to remove the last server".to_string(), false);
            }
            cfg.remove(&id);
            (String::new(), true)
        })
    }

    // propose_config_change enforces the guards, appends the config entry,
    // applies it immediately (append-time rule!), and waits for commitment under
    // the NEW config's majority.
    fn propose_config_change<F>(self: &Arc<Self>, mutate: F) -> MembershipReply
    where
        F: FnOnce(&mut ConfigMap) -> (String, bool),
    {
        let (tx, rx) = std::sync::mpsc::channel::<MembershipReply>();
        let idx;
        {
            let mut st = self.inner.lock().unwrap();
            if st.role != LEADER {
                let hint = st.leader_hint.clone();
                return MembershipReply {
                    status: STATUS_NOT_LEADER.to_string(),
                    leader_hint: hint,
                    ..Default::default()
                };
            }

            // ── guard a: an own-term entry must already be committed ──
            if st.commit_index < st.noop_index {
                return MembershipReply {
                    status: "retry".to_string(),
                    detail: "leader has not yet committed an entry in its term (guard a) — try again shortly".to_string(),
                    ..Default::default()
                };
            }
            // ── guard b: at most one membership change in flight ──
            if st.config_index > st.commit_index {
                return MembershipReply {
                    status: "in_progress".to_string(),
                    detail: format!(
                        "previous membership change (config @{}) not yet committed (guard b)",
                        st.config_index
                    ),
                    ..Default::default()
                };
            }

            // Build the COMPLETE new membership map (entries carry whole configs,
            // not diffs — a node must never have to replay history to know who is
            // in the cluster).
            let mut new_cfg = st.config.clone();
            let (detail, ok) = mutate(&mut new_cfg);
            if !ok {
                return MembershipReply {
                    status: "rejected".to_string(),
                    detail,
                    ..Default::default()
                };
            }

            let term = st.current_term;
            let e = st.log.append(LogEntry {
                index: 0,
                term,
                typ: ENTRY_CONFIG.to_string(),
                command: None,
                config: Some(new_cfg),
            });
            self.persist_locked(&mut st);
            self.set_config_locked(&mut st, &e); // effective NOW, on us, before it ever replicates

            idx = e.index;
            st.config_waiters.insert(idx, tx); // resolved by the applier when e commits
            self.trigger_replication_locked(&mut st);
            self.maybe_advance_commit_locked(&mut st);
        } // lock dropped before we wait

        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(r) => r,
            Err(_) => {
                let mut st = self.inner.lock().unwrap();
                st.config_waiters.remove(&idx);
                MembershipReply {
                    status: STATUS_TIMEOUT.to_string(),
                    detail: format!("config entry @{} did not commit in time", idx),
                    ..Default::default()
                }
            }
        }
    }
}
