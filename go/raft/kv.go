// kv.go — the replicated state machine: a key→value map with exactly-once
// request deduplication.
//
// Raft itself never looks inside commands; it only agrees on their ORDER.
// This file is the thing that order is for: every node feeds the same
// committed entries, in the same order, into KVStore.Apply — and determinism
// does the rest (same input sequence ⇒ same map on every node).
//
// No locking here: the applier goroutine (raft.go) is the only caller of
// Apply, and it already holds rf.mu for SnapshotData/Restore.
package raft

import "encoding/json"

// dedupRecord remembers the LAST reply produced for a client, keyed by its
// per-client sequence number. One record per client suffices because a
// well-behaved client sends one request at a time and only bumps seq after
// a success — so a retry always carries the highest seq we have seen.
type dedupRecord struct {
	Seq   uint64 `json:"seq"`
	Value string `json:"value"`
	Found bool   `json:"found"`
}

// KVStore is the application. Swap this file for anything deterministic
// (a counter, a queue, a lock service) and Raft neither knows nor cares.
type KVStore struct {
	Data  map[string]string       `json:"kv"`
	Dedup map[string]*dedupRecord `json:"dedup"`
}

func NewKVStore() *KVStore {
	return &KVStore{Data: map[string]string{}, Dedup: map[string]*dedupRecord{}}
}

// Apply executes one committed command and returns the client-visible reply.
//
// The dedup dance gives EXACTLY-ONCE semantics on top of Raft's "at least
// once committed" (a client that times out retries; its first attempt may
// have committed anyway):
//   - retry of an already-applied command (seq == last seen) → replay the
//     saved reply WITHOUT re-executing. Re-running a put is harmless, but
//     re-running an append/increment style op would corrupt state — so the
//     mechanism is general even where this KV wouldn't strictly need it.
//   - seq < last seen → an ancient duplicate; client moved on; answer is
//     never read, anything truthful is fine.
func (kv *KVStore) Apply(cmd Command) ClientReply {
	if rec, ok := kv.Dedup[cmd.ClientID]; ok && cmd.Seq <= rec.Seq {
		return ClientReply{Status: StatusOK, Value: rec.Value, Found: rec.Found}
	}

	rec := &dedupRecord{Seq: cmd.Seq}
	switch cmd.Op {
	case "put":
		kv.Data[cmd.Key] = cmd.Value
	case "delete":
		delete(kv.Data, cmd.Key)
	case "get":
		// Reads also travel through the log (see docs/protocol.md §5): by
		// the time a get is APPLIED, this node provably was leader for its
		// index — the answer is linearizable, never stale.
		rec.Value, rec.Found = kv.Data[cmd.Key]
	}
	kv.Dedup[cmd.ClientID] = rec
	return ClientReply{Status: StatusOK, Value: rec.Value, Found: rec.Found}
}

// SnapshotData serializes the ENTIRE machine — including the dedup table!
// Forgetting dedup in snapshots is a classic bug: a node restored from
// snapshot would re-execute a retried command it had already applied.
func (kv *KVStore) SnapshotData() (json.RawMessage, error) {
	return json.Marshal(kv)
}

// Restore replaces the machine wholesale with a snapshot's content.
func (kv *KVStore) Restore(data json.RawMessage) error {
	fresh := NewKVStore()
	if err := json.Unmarshal(data, fresh); err != nil {
		return err
	}
	*kv = *fresh
	return nil
}
