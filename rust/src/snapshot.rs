// snapshot.rs — log compaction (§7): taking snapshots, restarting from them,
// and the InstallSnapshot RPC for followers that fell behind the compaction
// horizon.
//
// The idea: once entries are APPLIED, the state machine itself is a perfect
// summary of them. Persist that summary (plus the index/term it covers, plus
// the membership at that point) and the log prefix becomes redundant — throw
// it away. The price: a follower needing a discarded entry can no longer be
// repaired by AppendEntries; the leader must ship the whole snapshot instead.

use crate::messages::*;
use crate::persist::atomic_write_file;
use crate::raft::{max_u64, Raft, RaftState, LEADER};
use crate::trace::TraceRpc;
use crate::trace;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

// SnapshotFile is the on-disk schema of snapshot.json (protocol.md §8).
// Config rides inside because a node restored ONLY from a snapshot must still
// know who its peers are.
#[derive(Serialize, Deserialize)]
pub struct SnapshotFile {
    #[serde(rename = "lastIncludedIndex")]
    pub last_included_index: u64,
    #[serde(rename = "lastIncludedTerm")]
    pub last_included_term: u64,
    pub config: ConfigMap,
    pub machine: serde_json::Value,
}

impl Raft {
    pub fn snapshot_path(&self) -> PathBuf {
        Path::new(&self.data_dir).join("snapshot.json")
    }

    // approx_log_bytes_locked estimates the live log's size to decide when to
    // compact. An estimate is plenty: the threshold is a heuristic, not a limit.
    pub fn approx_log_bytes_locked(&self, st: &RaftState) -> usize {
        let mut total = 0usize;
        for e in &st.log.entries {
            total += 24; // index+term+type overhead
            if let Some(cmd) = &e.command {
                total += cmd.key.len() + cmd.value.len() + cmd.client_id.len() + 24;
            }
            if let Some(cfg) = &e.config {
                total += 24 * cfg.len();
            }
        }
        total
    }

    // maybe_snapshot_locked is called by the applier after each apply batch: if
    // the live log outgrew the threshold, fold everything applied so far into a
    // snapshot. Only APPLIED entries can be compacted — the snapshot is
    // literally the serialized result of applying them.
    pub fn maybe_snapshot_locked(&self, st: &mut RaftState) {
        if st.last_applied <= st.log.last_included_index {
            return; // nothing new to compact
        }
        if self.approx_log_bytes_locked(st) < self.opts.snapshot_threshold {
            return; // log still small; compaction not worth it
        }
        self.take_snapshot_locked(st);
    }

    // force_snapshot is the admin/REPL hook ("snapshot N") for demos.
    pub fn force_snapshot(&self) -> u64 {
        let mut st = self.inner.lock().unwrap();
        if st.last_applied > st.log.last_included_index {
            self.take_snapshot_locked(&mut st);
        }
        st.log.last_included_index
    }

    // take_snapshot_locked does the actual compaction, in must-not-reorder order:
    //
    //   1. serialize the machine as of last_applied
    //   2. write snapshot.json durably           ← the point of no return
    //   3. truncate the log prefix in memory
    //   4. persist the shrunken log
    //
    // Crash between 2 and 4? Disk holds the new snapshot AND the old full log —
    // redundant but consistent; startup reconciles. Truncating BEFORE the
    // snapshot were durable would be the unrecoverable order.
    pub fn take_snapshot_locked(&self, st: &mut RaftState) {
        if st.dead {
            return;
        }
        let index = st.last_applied;
        let term = match st.log.term_at(index) {
            Some(t) => t,
            None => return, // already compacted past last_applied (snapshot raced in)
        };
        let machine = st.kv.snapshot_data();
        let cfg = st.config.clone();
        let snap = SnapshotFile {
            last_included_index: index,
            last_included_term: term,
            config: cfg.clone(),
            machine,
        };
        let b = serde_json::to_vec(&snap).expect("snapshot: marshal cannot fail");
        if let Err(e) = atomic_write_file(&self.snapshot_path(), &b) {
            panic!("snapshot: {}", e);
        }

        st.log.compact_to(index, term);
        st.snapshot_config = cfg;
        self.persist_locked(st); // the log shrank; make that durable too
        let m = format!(
            "snapshot @{} (t{}), log compacted to [{},{}]",
            index,
            term,
            st.log.first_index(),
            st.log.last_index()
        );
        trace!(self, st, "snapshot_taken", m);
    }

    // load_snapshot (startup step 1, see Raft::new) restores machine + boundary
    // + config from disk. Missing file = never snapshotted, fine.
    pub fn load_snapshot(&self, st: &mut RaftState) -> Result<(), String> {
        let path = self.snapshot_path();
        let b = match fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(format!("load_snapshot: {}", e)),
        };
        let snap: SnapshotFile =
            serde_json::from_slice(&b).map_err(|e| format!("load_snapshot parse: {}", e))?;
        st.kv.restore(&snap.machine)?;
        st.log
            .reset_to_snapshot(snap.last_included_index, snap.last_included_term);
        st.config = snap.config.clone();
        st.snapshot_config = snap.config;
        st.config_index = snap.last_included_index;
        Ok(())
    }

    // ─────────────────────── Leader side (sending) ───────────────────────

    // send_snapshot_to ships our whole snapshot to a peer whose next_index fell
    // below the compaction horizon. Called by the replicator WITHOUT the lock.
    pub fn send_snapshot_to(self: &Arc<Self>, peer: &str, addr: &str) {
        let term;
        let args: InstallSnapshotArgs;
        {
            let st = self.inner.lock().unwrap();
            if st.role != LEADER || st.dead {
                return;
            }
            // Read the snapshot back from disk: it is the durable, consistent
            // copy (the in-memory kv keeps moving past the snapshot point).
            let b = match fs::read(self.snapshot_path()) {
                Ok(b) => b,
                Err(_) => return, // no snapshot file yet; replicator reconsiders next round
            };
            let snap: SnapshotFile = match serde_json::from_slice(&b) {
                Ok(s) => s,
                Err(_) => return,
            };
            term = st.current_term;
            args = InstallSnapshotArgs {
                term,
                leader_id: self.id.clone(),
                last_included_index: snap.last_included_index,
                last_included_term: snap.last_included_term,
                config: snap.config,
                machine: snap.machine,
            };
        }

        let _reply: InstallSnapshotReply =
            match self.send_rpc(peer, addr, MSG_INSTALL_SNAPSHOT, &args) {
                Some(r) => r,
                None => return,
            };

        let mut st = self.inner.lock().unwrap();
        // ── REVALIDATE ──
        if _reply.term > st.current_term {
            self.become_follower_locked(&mut st, _reply.term, "");
            return;
        }
        if st.role != LEADER || st.current_term != term {
            return;
        }
        // The peer now provably holds everything up to the snapshot boundary;
        // resume ordinary AppendEntries from just above it.
        let cur = st.match_index.get(peer).copied().unwrap_or(0);
        if args.last_included_index > cur {
            st.match_index
                .insert(peer.to_string(), args.last_included_index);
        }
        let next_cur = st.next_index.get(peer).copied().unwrap_or(0);
        st.next_index
            .insert(peer.to_string(), max_u64(next_cur, args.last_included_index + 1));
        let m = format!(
            "peer {} caught up to @{} via InstallSnapshot",
            peer, args.last_included_index
        );
        trace!(
            self.as_ref(),
            &st,
            "snapshot_taken",
            m,
            Some(TraceRpc {
                dir: "recv".to_string(),
                peer: peer.to_string(),
                typ: MSG_INSTALL_SNAPSHOT.to_string(),
            })
        );
        self.maybe_advance_commit_locked(&mut st);
    }

    // ─────────────────────── Follower side (receiving) ───────────────────────

    // handle_install_snapshot replaces our (lagging) state with the leader's
    // snapshot. The same term etiquette as AppendEntries applies — a snapshot
    // from a legitimate leader is also a sign of leader liveness (timer reset).
    pub fn handle_install_snapshot(&self, args: &InstallSnapshotArgs) -> InstallSnapshotReply {
        let mut st = self.inner.lock().unwrap();
        if st.dead {
            return InstallSnapshotReply {
                term: st.current_term,
            };
        }

        let m = format!(
            "InstallSnapshot ← {} (covers up to @{})",
            args.leader_id, args.last_included_index
        );
        trace!(
            self,
            &st,
            "rpc_recv",
            m,
            Some(TraceRpc {
                dir: "recv".to_string(),
                peer: args.leader_id.clone(),
                typ: MSG_INSTALL_SNAPSHOT.to_string(),
            })
        );

        if args.term < st.current_term {
            return InstallSnapshotReply {
                term: st.current_term,
            }; // stale leader
        }
        if args.term > st.current_term || st.role != crate::raft::FOLLOWER {
            self.become_follower_locked(&mut st, args.term, &args.leader_id);
        }
        st.leader_hint = args.leader_id.clone();
        self.reset_election_timer_locked(&mut st);

        // Stale or duplicate snapshot (we already have everything it covers):
        // installing it would REWIND lastApplied — refuse.
        if args.last_included_index <= st.commit_index {
            return InstallSnapshotReply {
                term: st.current_term,
            };
        }

        // Durable first, exactly like take_snapshot_locked: once we ack, the
        // leader may assume we hold this prefix forever.
        let cfg = args.config.clone();
        let snap = SnapshotFile {
            last_included_index: args.last_included_index,
            last_included_term: args.last_included_term,
            config: cfg.clone(),
            machine: args.machine.clone(),
        };
        let b = serde_json::to_vec(&snap).expect("install-snapshot: marshal cannot fail");
        if let Err(e) = atomic_write_file(&self.snapshot_path(), &b) {
            panic!("install-snapshot: {}", e);
        }

        // Adopt it wholesale: machine, log boundary, membership, progress.
        if let Err(e) = st.kv.restore(&args.machine) {
            panic!("install-snapshot: bad machine data: {}", e);
        }
        st.log
            .reset_to_snapshot(args.last_included_index, args.last_included_term);
        st.snapshot_config = cfg.clone();
        st.config = cfg;
        st.config_index = args.last_included_index;
        st.commit_index = args.last_included_index;
        st.last_applied = args.last_included_index;
        self.persist_locked(&mut st); // the (now empty) log must be durable as such

        let m = format!(
            "installed snapshot @{} from {} — state machine replaced",
            args.last_included_index, args.leader_id
        );
        trace!(self, &st, "snapshot_installed", m);
        InstallSnapshotReply {
            term: st.current_term,
        }
    }
}
