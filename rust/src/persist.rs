// persist.rs — durability for Figure 2's three persistent fields:
// currentTerm, votedFor, and the log.
//
// WHY exactly these three (and nothing else)? Each guards a promise a node
// must not forget across a crash:
//
//   votedFor    — "I voted for X in term T." Forget it, restart, vote for Y:
//                 term T now has two majorities ⇒ two leaders ⇒ split brain.
//   currentTerm — forget it and you might re-enter an old term and accept a
//                 deposed leader's writes, or vote twice (see above).
//   log         — an acked AppendEntries is a promise the entry is durable;
//                 commitment is justified by counting such promises. A node
//                 that forgets acked entries silently shrinks the majority.
//
// And why commitIndex is NOT persisted: it is derivable. After restart it
// rises again from the next leader's leaderCommit — safe, because anything
// committed is on a majority and a new leader (§5.4.1) must hold it.
//
// persist_locked is deliberately called UNDER the state lock, BEFORE the RPC
// reply is sent. The ordering "durable, then acknowledge" is the entire point;
// doing I/O under a lock is the price of making the ordering obvious.

use crate::messages::LogEntry;
use crate::raft::{or_none, Raft, RaftState};
use crate::trace;
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

// PersistentState is the on-disk schema of raft-state.json (protocol.md §8).
#[derive(Serialize, Deserialize)]
struct PersistentState {
    #[serde(rename = "currentTerm")]
    current_term: u64,
    #[serde(rename = "votedFor")]
    voted_for: String,
    log: Vec<LogEntry>,
}

impl Raft {
    pub fn state_path(&self) -> PathBuf {
        Path::new(&self.data_dir).join("raft-state.json")
    }

    // persist_locked writes term+vote+log atomically. Crash-safety of the write
    // itself comes from the tmp→fsync→rename dance in atomic_write_file: a crash
    // at ANY instant leaves either the complete old file or the complete new
    // file — never a torn half-written one.
    pub fn persist_locked(&self, st: &RaftState) {
        if st.dead {
            return; // a killed node makes no more promises (its disk may be gone)
        }
        let s = PersistentState {
            current_term: st.current_term,
            voted_for: st.voted_for.clone(),
            log: st.log.entries.clone(),
        };
        let b = serde_json::to_vec(&s).expect("persist: marshal cannot fail with these types");
        if let Err(e) = atomic_write_file(&self.state_path(), &b) {
            // A node that cannot persist cannot keep promises. Crashing is the
            // honest move — Raft tolerates crashed nodes, not lying ones.
            panic!("persist: {}", e);
        }
    }

    // load_state restores term/vote/log on startup. Missing file = first boot.
    pub fn load_state(&self, st: &mut RaftState) -> Result<(), String> {
        let path = self.state_path();
        let b = match fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(format!("load_state: {}", e)),
        };
        let s: PersistentState =
            serde_json::from_slice(&b).map_err(|e| format!("load_state parse: {}", e))?;
        st.current_term = s.current_term;
        st.voted_for = s.voted_for.clone();
        st.log.entries = s.log;
        let m = format!(
            "restored from disk: term={} votedFor={} entries={}",
            s.current_term,
            or_none(&s.voted_for),
            st.log.entries.len()
        );
        trace!(self, st, "persist", m);
        Ok(())
    }
}

// atomic_write_file is the classic crash-safe replace:
//
//   write tmp → fsync tmp → rename over target → fsync directory.
//
// rename(2) is atomic on POSIX; the directory fsync makes the rename itself
// durable (without it, a power cut can resurrect the old name).
//
// Cross-language note: Go uses os.OpenFile + f.Sync + os.Rename + dir.Sync.
// Rust's std maps these one-for-one: File::create / sync_all / fs::rename / and
// File::open(dir).sync_all() for the directory fsync.
pub fn atomic_write_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let tmp = {
        let mut p = path.as_os_str().to_owned();
        p.push(".tmp");
        PathBuf::from(p)
    };
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?; // data hits the platter (or its lie of one)
    } // File closed at end of scope (Go's f.Close())
    fs::rename(&tmp, path)?; // atomic swap
                             // fsync the directory so the rename survives power loss too.
    if let Some(dir) = path.parent() {
        // Opening a directory and sync_all'ing it is the std-only way to fsync a
        // directory on Unix; harmless elsewhere.
        if let Ok(dirf) = fs::File::open(dir) {
            let _ = dirf.sync_all();
        }
    }
    Ok(())
}
