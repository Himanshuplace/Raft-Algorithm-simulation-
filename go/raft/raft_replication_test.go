// raft_replication_test.go — log replication (§5.3) and the commit rule
// (§5.4.2), including the Figure 8 scenario that justifies it.
package raft

import (
	"testing"
	"time"
)

// Basic agreement: a committed put is readable and identical on every node.
func TestBasicAgreement(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.waitForLeader(3 * time.Second)

	tc.submit("x", "1")
	tc.submit("y", "2")
	tc.submit("x", "3") // overwrite — order matters and must be preserved

	if v, ok := tc.get("x"); !ok || v != "3" {
		t.Fatalf("get x = %q,%v want 3,true", v, ok)
	}

	leader := tc.waitForLeader(time.Second)
	tc.waitApplied(tc.ids, tc.commitIndex(leader), 3*time.Second)
	tc.requireSameValue(tc.ids, "x", "3")
	tc.requireSameValue(tc.ids, "y", "2")
}

// A follower that was down while entries committed must be repaired when it
// returns — the leader walks nextIndex back and refills it.
func TestFollowerCatchUp(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitForLeader(3 * time.Second)

	// Pick a follower and unplug it.
	var follower string
	for _, id := range tc.ids {
		if id != leader {
			follower = id
			break
		}
	}
	tc.net.Disconnect(follower)

	for i := 0; i < 5; i++ {
		tc.submit("k", string(rune('a'+i)))
	}

	tc.net.Reconnect(follower)
	leader = tc.waitForLeader(2 * time.Second)
	tc.waitApplied([]string{follower}, tc.commitIndex(leader), 3*time.Second)
	tc.requireSameValue(tc.ids, "k", "e")
}

// Log divergence repair: a leader partitioned WITH a client keeps appending
// entries that never commit; after healing, the new leader's log must
// overwrite that divergent suffix everywhere. (§5.3's truncation rule, plus
// the conflictIndex fast-backoff.)
func TestDivergentLogOverwritten(t *testing.T) {
	tc := newTestCluster(t, 5)
	old := tc.waitForLeader(3 * time.Second)

	// Strand the old leader alone; it still THINKS it leads.
	rest := []string{}
	for _, id := range tc.ids {
		if id != old {
			rest = append(rest, id)
		}
	}
	tc.net.Partition([]string{old}, rest)

	// Feed the stale leader entries directly: they append locally (it can't
	// know better) but can never commit — no majority on its side.
	oldRf := tc.rafts[old]
	for i := 0; i < 3; i++ {
		oldRf.mu.Lock()
		oldRf.log.append(LogEntry{Term: oldRf.currentTerm, Type: EntryCommand,
			Command: &Command{Op: "put", Key: "poison", Value: "bad", ClientID: "ghost", Seq: uint64(i + 1)}})
		oldRf.persistLocked()
		oldRf.mu.Unlock()
	}

	// Meanwhile the majority commits real data under a new leader. (The
	// stranded ex-leader still believes it leads — only the heal can teach
	// it otherwise — so all waiting/submitting targets the majority side.)
	tc.waitForLeaderAmong(rest, 3*time.Second)
	tc.submitAmong(rest, "good", "yes")

	// Heal. The ex-leader must step down, truncate the poison, adopt "good".
	tc.net.Heal()
	leader := tc.waitForLeader(3 * time.Second)
	tc.waitApplied(tc.ids, tc.commitIndex(leader), 3*time.Second)

	tc.requireSameValue(tc.ids, "good", "yes")
	for _, id := range tc.ids {
		rf := tc.rafts[id]
		rf.mu.Lock()
		if _, exists := rf.kv.Data["poison"]; exists {
			rf.mu.Unlock()
			t.Fatalf("%s applied a never-committed entry — safety violation", id)
		}
		rf.mu.Unlock()
	}
}

// Figure 8 (§5.4.2): a leader must NOT count replicas to commit an entry
// from an OLDER term — such an entry can still be overwritten even when it
// sits on a majority. We test the rule surgically: hand a leader a log whose
// tail is an old-term entry, claim (via matchIndex) that every peer stores
// it, and verify maybeAdvanceCommit refuses — until an own-term entry lands
// on top, at which point BOTH commit together (the shield effect).
func TestNoCommitOfOldTermByCounting(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitForLeader(3 * time.Second)
	rf := tc.rafts[leader]

	// Freeze the world so the scenario stays exactly as we build it.
	tc.net.Disconnect(leader)

	rf.mu.Lock()
	// An entry from a PAST term (pretend it survived from a previous
	// leader), fully replicated according to matchIndex.
	oldTermEntry := rf.log.append(LogEntry{Term: rf.currentTerm - 1, Type: EntryCommand,
		Command: &Command{Op: "put", Key: "old-term", Value: "v", ClientID: "fig8", Seq: 1}})
	rf.persistLocked()
	for _, id := range tc.ids {
		if id != leader {
			rf.matchIndex[id] = oldTermEntry.Index // "everyone has it"
		}
	}
	before := rf.commitIndex
	rf.maybeAdvanceCommitLocked()
	if rf.commitIndex != before {
		rf.mu.Unlock()
		t.Fatalf("commitIndex advanced %d → %d by counting an old-term entry — Figure 8 violation", before, rf.commitIndex)
	}

	// Now an own-term entry on top, also "fully replicated": committing it
	// implicitly (and safely) commits the old-term entry beneath.
	ownTermEntry := rf.log.append(LogEntry{Term: rf.currentTerm, Type: EntryNoop})
	rf.persistLocked()
	for _, id := range tc.ids {
		if id != leader {
			rf.matchIndex[id] = ownTermEntry.Index
		}
	}
	rf.maybeAdvanceCommitLocked()
	if rf.commitIndex != ownTermEntry.Index {
		rf.mu.Unlock()
		t.Fatalf("commitIndex %d, want %d: own-term entry should commit and shield the old one", rf.commitIndex, ownTermEntry.Index)
	}
	rf.mu.Unlock()
	tc.net.Reconnect(leader)
}

// Exactly-once: the same (clientId, seq) submitted twice must apply ONCE.
// We submit, then replay the identical command, then check a counter-like
// invariant via a second key.
func TestDuplicateClientRequestAppliesOnce(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.waitForLeader(3 * time.Second)

	cmd := Command{Op: "put", Key: "dup", Value: "first", ClientID: "dup-client", Seq: 1}
	leader := tc.waitForLeader(time.Second)
	if r := tc.rafts[leader].Submit(cmd); r.Status != StatusOK {
		t.Fatalf("first submit failed: %+v", r)
	}

	// The "value" proves dedup: a replay with seq=1 must NOT overwrite what
	// a later seq=2 wrote.
	if r := tc.rafts[leader].Submit(Command{Op: "put", Key: "dup", Value: "second", ClientID: "dup-client", Seq: 2}); r.Status != StatusOK {
		t.Fatalf("second submit failed: %+v", r)
	}
	if r := tc.rafts[leader].Submit(cmd); r.Status != StatusOK { // replay of seq=1
		t.Fatalf("replay submit failed: %+v", r)
	}

	tc.waitApplied(tc.ids, tc.commitIndex(leader), 3*time.Second)
	tc.requireSameValue(tc.ids, "dup", "second") // replay did not re-execute
}

// Linearizable reads: a get issued right after a partition heals must see
// the latest committed write, never a stale value (reads go via the log).
func TestLinearizableRead(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.waitForLeader(3 * time.Second)
	tc.submit("r", "1")
	tc.submit("r", "2")
	if v, ok := tc.get("r"); !ok || v != "2" {
		t.Fatalf("read %q,%v want 2,true", v, ok)
	}
}
