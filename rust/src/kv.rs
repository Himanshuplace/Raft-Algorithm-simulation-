// kv.rs — the replicated state machine: a key→value map with exactly-once
// request deduplication.
//
// Raft itself never looks inside commands; it only agrees on their ORDER.
// This file is the thing that order is for: every node feeds the same
// committed entries, in the same order, into KVStore::apply — and determinism
// does the rest (same input sequence ⇒ same map on every node).
//
// No locking here: the applier thread (raft.rs) is the only caller of apply,
// and it already holds the state lock for snapshot_data/restore.

use crate::messages::{ClientReply, Command, STATUS_OK};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

// DedupRecord remembers the LAST reply produced for a client, keyed by its
// per-client sequence number. One record per client suffices because a
// well-behaved client sends one request at a time and only bumps seq after
// a success — so a retry always carries the highest seq we have seen.
//
// We use BTreeMap for both maps so the serialized snapshot has a deterministic
// key order matching Go's sorted-map JSON output (byte-compatible snapshots).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DedupRecord {
    pub seq: u64,
    pub value: String,
    pub found: bool,
}

// KVStore is the application. Swap this file for anything deterministic
// (a counter, a queue, a lock service) and Raft neither knows nor cares.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KVStore {
    #[serde(rename = "kv")]
    pub data: BTreeMap<String, String>,
    pub dedup: BTreeMap<String, DedupRecord>,
}

impl KVStore {
    pub fn new() -> KVStore {
        KVStore {
            data: BTreeMap::new(),
            dedup: BTreeMap::new(),
        }
    }

    // apply executes one committed command and returns the client-visible reply.
    //
    // The dedup dance gives EXACTLY-ONCE semantics on top of Raft's "at least
    // once committed" (a client that times out retries; its first attempt may
    // have committed anyway):
    //   - retry of an already-applied command (seq <= last seen) → replay the
    //     saved reply WITHOUT re-executing. Re-running a put is harmless, but
    //     re-running an append/increment style op would corrupt state — so the
    //     mechanism is general even where this KV wouldn't strictly need it.
    //   - seq < last seen → an ancient duplicate; client moved on; answer is
    //     never read, anything truthful is fine.
    pub fn apply(&mut self, cmd: &Command) -> ClientReply {
        if let Some(rec) = self.dedup.get(&cmd.client_id) {
            if cmd.seq <= rec.seq {
                return ClientReply {
                    status: STATUS_OK.to_string(),
                    value: rec.value.clone(),
                    found: rec.found,
                    leader_hint: String::new(),
                };
            }
        }

        let mut rec = DedupRecord {
            seq: cmd.seq,
            value: String::new(),
            found: false,
        };
        match cmd.op.as_str() {
            "put" => {
                self.data.insert(cmd.key.clone(), cmd.value.clone());
            }
            "delete" => {
                self.data.remove(&cmd.key);
            }
            "get" => {
                // Reads also travel through the log (see docs/protocol.md §5):
                // by the time a get is APPLIED, this node provably was leader
                // for its index — the answer is linearizable, never stale.
                match self.data.get(&cmd.key) {
                    Some(v) => {
                        rec.value = v.clone();
                        rec.found = true;
                    }
                    None => {
                        rec.value = String::new();
                        rec.found = false;
                    }
                }
            }
            _ => {}
        }
        let reply = ClientReply {
            status: STATUS_OK.to_string(),
            value: rec.value.clone(),
            found: rec.found,
            leader_hint: String::new(),
        };
        self.dedup.insert(cmd.client_id.clone(), rec);
        reply
    }

    // snapshot_data serializes the ENTIRE machine — including the dedup table!
    // Forgetting dedup in snapshots is a classic bug: a node restored from
    // snapshot would re-execute a retried command it had already applied.
    pub fn snapshot_data(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("kv: snapshot marshal cannot fail")
    }

    // restore replaces the machine wholesale with a snapshot's content.
    pub fn restore(&mut self, data: &serde_json::Value) -> Result<(), String> {
        let fresh: KVStore =
            serde_json::from_value(data.clone()).map_err(|e| format!("kv restore: {}", e))?;
        *self = fresh;
        Ok(())
    }
}

impl Default for KVStore {
    fn default() -> Self {
        KVStore::new()
    }
}
