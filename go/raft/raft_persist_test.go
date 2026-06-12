// raft_persist_test.go — crash/restart durability (Figure 2's persistence
// requirements) and log compaction (§7).
package raft

import (
	"testing"
	"time"
)

// Crash every node after committing data; restart all; the data must still
// be there and a leader must emerge from purely-restored state.
func TestRestartClusterKeepsData(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.waitForLeader(3 * time.Second)
	tc.submit("persisted", "yes")
	tc.submit("count", "42")

	for _, id := range tc.ids {
		tc.crash(id)
	}
	for _, id := range tc.ids {
		tc.restart(id, tc.peersMap())
	}

	tc.waitForLeader(5 * time.Second)
	if v, ok := tc.get("persisted"); !ok || v != "yes" {
		t.Fatalf("after full restart: get persisted = %q,%v", v, ok)
	}
	if v, _ := tc.get("count"); v != "42" {
		t.Fatalf("after full restart: get count = %q", v)
	}
}

// votedFor must survive a crash: a node that voted, crashed, and restarted
// within the SAME term must refuse to vote for a different candidate.
func TestVoteSurvivesRestart(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.waitForLeader(3 * time.Second)

	id := "n1"
	rf := tc.rafts[id]
	rf.mu.Lock()
	term := rf.currentTerm + 10 // far-future term, nobody else is there yet
	rf.mu.Unlock()

	// Vote for X in `term` via the public handler (persists internally).
	reply := rf.HandleRequestVote(&RequestVoteArgs{Term: term, CandidateID: "nX", LastLogIndex: 999, LastLogTerm: 999})
	if !reply.VoteGranted {
		t.Fatalf("setup vote not granted: %+v", reply)
	}

	tc.crash(id)
	tc.restart(id, tc.peersMap())
	rf = tc.rafts[id]

	// Same term, different candidate, even better log: MUST be denied.
	reply = rf.HandleRequestVote(&RequestVoteArgs{Term: term, CandidateID: "nY", LastLogIndex: 9999, LastLogTerm: 9999})
	if reply.VoteGranted {
		t.Fatal("restarted node voted twice in one term — split-brain enabler")
	}
	// The original candidate asking again is fine (idempotent re-grant).
	reply = rf.HandleRequestVote(&RequestVoteArgs{Term: term, CandidateID: "nX", LastLogIndex: 999, LastLogTerm: 999})
	if !reply.VoteGranted {
		t.Fatal("idempotent re-grant to the same candidate was denied")
	}
}

// Snapshot then restart: the node must reload machine state from the
// snapshot and the (truncated) log without losing anything.
func TestSnapshotAndRestart(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.waitForLeader(3 * time.Second)

	for i := 0; i < 8; i++ {
		tc.submit("k", string(rune('0'+i)))
	}
	leader := tc.waitForLeader(time.Second)
	tc.waitApplied(tc.ids, tc.commitIndex(leader), 3*time.Second)

	// Force compaction everywhere.
	for _, id := range tc.ids {
		if idx := tc.rafts[id].ForceSnapshot(); idx == 0 {
			t.Fatalf("%s did not snapshot", id)
		}
	}

	// Full crash + restart: state now comes from snapshot + empty-ish log.
	for _, id := range tc.ids {
		tc.crash(id)
	}
	for _, id := range tc.ids {
		tc.restart(id, tc.peersMap())
	}
	tc.waitForLeader(5 * time.Second)
	if v, _ := tc.get("k"); v != "7" {
		t.Fatalf("after snapshot+restart: get k = %q want 7", v)
	}
}

// InstallSnapshot end-to-end: a follower that missed everything beyond the
// leader's compaction horizon must be caught up by snapshot, then continue
// with normal AppendEntries.
func TestInstallSnapshotCatchUp(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitForLeader(3 * time.Second)

	var straggler string
	for _, id := range tc.ids {
		if id != leader {
			straggler = id
			break
		}
	}
	tc.net.Disconnect(straggler)

	// Commit a batch, then compact the LEADER's log past it.
	for i := 0; i < 6; i++ {
		tc.submit("s", string(rune('a'+i)))
	}
	leader = tc.waitForLeader(time.Second)
	if idx := tc.rafts[leader].ForceSnapshot(); idx == 0 {
		t.Fatal("leader did not snapshot")
	}
	tc.submit("after", "snap") // some post-snapshot traffic too

	// The straggler returns. The entries it needs are GONE from the
	// leader's log — only InstallSnapshot can repair it.
	tc.net.Reconnect(straggler)
	leader = tc.waitForLeader(2 * time.Second)
	tc.waitApplied([]string{straggler}, tc.commitIndex(leader), 5*time.Second)

	tc.requireSameValue([]string{straggler}, "s", "f")
	tc.requireSameValue([]string{straggler}, "after", "snap")

	// And it really did come via snapshot: the straggler's log floor must
	// have jumped to the leader's compaction point.
	rf := tc.rafts[straggler]
	rf.mu.Lock()
	floor := rf.log.lastIncludedIndex
	rf.mu.Unlock()
	if floor == 0 {
		t.Fatal("straggler has no snapshot — it was repaired by AppendEntries?!")
	}
}
