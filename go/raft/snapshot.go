// snapshot.go — log compaction (§7): taking snapshots, restarting from them,
// and the InstallSnapshot RPC for followers that fell behind the compaction
// horizon.
//
// The idea: once entries are APPLIED, the state machine itself is a perfect
// summary of them. Persist that summary (plus the index/term it covers, plus
// the membership at that point) and the log prefix becomes redundant — throw
// it away. The price: a follower needing a discarded entry can no longer be
// repaired by AppendEntries; the leader must ship the whole snapshot instead.
package raft

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// snapshotFile is the on-disk schema of snapshot.json (protocol.md §8).
// Config rides inside because a node restored ONLY from a snapshot must
// still know who its peers are.
type snapshotFile struct {
	LastIncludedIndex uint64            `json:"lastIncludedIndex"`
	LastIncludedTerm  uint64            `json:"lastIncludedTerm"`
	Config            map[string]string `json:"config"`
	Machine           json.RawMessage   `json:"machine"`
}

func (rf *Raft) snapshotPath() string { return filepath.Join(rf.dataDir, "snapshot.json") }

// approxLogBytesLocked estimates the live log's size to decide when to
// compact. An estimate is plenty: the threshold is a heuristic, not a limit.
func (rf *Raft) approxLogBytesLocked() int {
	total := 0
	for i := range rf.log.entries {
		e := &rf.log.entries[i]
		total += 24 // index+term+type overhead
		if e.Command != nil {
			total += len(e.Command.Key) + len(e.Command.Value) + len(e.Command.ClientID) + 24
		}
		total += 24 * len(e.Config)
	}
	return total
}

// maybeSnapshotLocked is called by the applier after each apply batch: if the
// live log outgrew the threshold, fold everything applied so far into a
// snapshot. Only APPLIED entries can be compacted — the snapshot is literally
// the serialized result of applying them.
func (rf *Raft) maybeSnapshotLocked() {
	if rf.lastApplied <= rf.log.lastIncludedIndex {
		return // nothing new to compact
	}
	if rf.approxLogBytesLocked() < rf.opts.SnapshotThreshold {
		return // log still small; compaction not worth it
	}
	rf.takeSnapshotLocked()
}

// ForceSnapshot is the admin/REPL hook ("snapshot N") for demos.
func (rf *Raft) ForceSnapshot() uint64 {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.lastApplied > rf.log.lastIncludedIndex {
		rf.takeSnapshotLocked()
	}
	return rf.log.lastIncludedIndex
}

// takeSnapshotLocked does the actual compaction, in must-not-reorder order:
//
//  1. serialize the machine as of lastApplied
//  2. write snapshot.json durably           ← the point of no return
//  3. truncate the log prefix in memory
//  4. persist the shrunken log
//
// Crash between 2 and 4? Disk holds the new snapshot AND the old full log —
// redundant but consistent; startup reconciles. Truncating BEFORE the
// snapshot were durable would be the unrecoverable order.
func (rf *Raft) takeSnapshotLocked() {
	if rf.dead {
		return
	}
	index := rf.lastApplied
	term, ok := rf.log.termAt(index)
	if !ok {
		return // already compacted past lastApplied (snapshot raced in)
	}
	machine, err := rf.kv.SnapshotData()
	if err != nil {
		panic("snapshot: marshal machine: " + err.Error())
	}
	cfg := make(map[string]string, len(rf.config))
	for k, v := range rf.config {
		cfg[k] = v
	}
	snap := snapshotFile{LastIncludedIndex: index, LastIncludedTerm: term, Config: cfg, Machine: machine}
	b, err := json.Marshal(&snap)
	if err != nil {
		panic("snapshot: marshal: " + err.Error())
	}
	if err := atomicWriteFile(rf.snapshotPath(), b); err != nil {
		panic("snapshot: " + err.Error())
	}

	rf.log.compactTo(index, term)
	rf.snapshotConfig = cfg
	rf.persistLocked() // the log shrank; make that durable too
	rf.trace("snapshot_taken", "snapshot @"+itoa(index)+" (t"+itoa(term)+"), log compacted to ["+itoa(rf.log.firstIndex())+","+itoa(rf.log.lastIndex())+"]", nil)
}

// loadSnapshot (startup step 1, see NewRaft) restores machine + boundary +
// config from disk. Missing file = never snapshotted, fine.
func (rf *Raft) loadSnapshot() error {
	b, err := os.ReadFile(rf.snapshotPath())
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var snap snapshotFile
	if err := json.Unmarshal(b, &snap); err != nil {
		return err
	}
	if err := rf.kv.Restore(snap.Machine); err != nil {
		return err
	}
	rf.log.resetToSnapshot(snap.LastIncludedIndex, snap.LastIncludedTerm)
	rf.config = snap.Config
	rf.snapshotConfig = snap.Config
	rf.configIndex = snap.LastIncludedIndex
	return nil
}

// ─────────────────────────── Leader side (sending) ───────────────────────────

// sendSnapshotTo ships our whole snapshot to a peer whose nextIndex fell
// below the compaction horizon. Called by the replicator WITHOUT the lock.
func (rf *Raft) sendSnapshotTo(peer, addr string) {
	rf.mu.Lock()
	if rf.role != Leader || rf.dead {
		rf.mu.Unlock()
		return
	}
	// Read the snapshot back from disk: it is the durable, consistent copy
	// (the in-memory kv keeps moving past the snapshot point).
	b, err := os.ReadFile(rf.snapshotPath())
	if err != nil {
		rf.mu.Unlock()
		return // no snapshot file yet; replicator will reconsider next round
	}
	var snap snapshotFile
	if err := json.Unmarshal(b, &snap); err != nil {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	args := InstallSnapshotArgs{
		Term:              term,
		LeaderID:          rf.id,
		LastIncludedIndex: snap.LastIncludedIndex,
		LastIncludedTerm:  snap.LastIncludedTerm,
		Config:            snap.Config,
		Machine:           snap.Machine,
	}
	rf.mu.Unlock()

	var reply InstallSnapshotReply
	if !rf.sendRPC(peer, addr, MsgInstallSnapshot, &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	// ── REVALIDATE ──
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term, "")
		return
	}
	if rf.role != Leader || rf.currentTerm != term {
		return
	}
	// The peer now provably holds everything up to the snapshot boundary;
	// resume ordinary AppendEntries from just above it.
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
	}
	rf.nextIndex[peer] = maxU64(rf.nextIndex[peer], args.LastIncludedIndex+1)
	rf.trace("snapshot_taken", "peer "+peer+" caught up to @"+itoa(args.LastIncludedIndex)+" via InstallSnapshot", &TraceRPC{Dir: "recv", Peer: peer, Type: MsgInstallSnapshot})
	rf.maybeAdvanceCommitLocked()
}

// ─────────────────────────── Follower side (receiving) ───────────────────────────

// HandleInstallSnapshot replaces our (lagging) state with the leader's
// snapshot. The same term etiquette as AppendEntries applies — a snapshot
// from a legitimate leader is also a sign of leader liveness (timer reset).
func (rf *Raft) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead {
		return &InstallSnapshotReply{Term: rf.currentTerm}
	}

	rf.trace("rpc_recv", "InstallSnapshot ← "+args.LeaderID+" (covers up to @"+itoa(args.LastIncludedIndex)+")", &TraceRPC{Dir: "recv", Peer: args.LeaderID, Type: MsgInstallSnapshot})

	if args.Term < rf.currentTerm {
		return &InstallSnapshotReply{Term: rf.currentTerm} // stale leader
	}
	if args.Term > rf.currentTerm || rf.role != Follower {
		rf.becomeFollowerLocked(args.Term, args.LeaderID)
	}
	rf.leaderHint = args.LeaderID
	rf.resetElectionTimerLocked()

	// Stale or duplicate snapshot (we already have everything it covers):
	// installing it would REWIND lastApplied — refuse.
	if args.LastIncludedIndex <= rf.commitIndex {
		return &InstallSnapshotReply{Term: rf.currentTerm}
	}

	// Durable first, exactly like takeSnapshotLocked: once we ack, the
	// leader may assume we hold this prefix forever.
	cfg := make(map[string]string, len(args.Config))
	for k, v := range args.Config {
		cfg[k] = v
	}
	snap := snapshotFile{
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
		Config:            cfg,
		Machine:           args.Machine,
	}
	b, err := json.Marshal(&snap)
	if err != nil {
		panic("install-snapshot: marshal: " + err.Error())
	}
	if err := atomicWriteFile(rf.snapshotPath(), b); err != nil {
		panic("install-snapshot: " + err.Error())
	}

	// Adopt it wholesale: machine, log boundary, membership, progress.
	if err := rf.kv.Restore(args.Machine); err != nil {
		panic("install-snapshot: bad machine data: " + err.Error())
	}
	rf.log.resetToSnapshot(args.LastIncludedIndex, args.LastIncludedTerm)
	rf.snapshotConfig = cfg
	rf.config = cfg
	rf.configIndex = args.LastIncludedIndex
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex
	rf.persistLocked() // the (now empty) log must be durable as such

	rf.trace("snapshot_installed", "installed snapshot @"+itoa(args.LastIncludedIndex)+" from "+args.LeaderID+" — state machine replaced", nil)
	return &InstallSnapshotReply{Term: rf.currentTerm}
}
