// raft_membership_test.go — single-server membership changes (dissertation
// chapter 4) and their two safety guards.
package raft

import (
	"fmt"
	"testing"
	"time"
)

// mustChangeMembership retries a membership change the way a real client
// would: "retry" (guard a — leader's no-op not yet committed), "in_progress"
// (guard b) and "not_leader" all deserve another attempt shortly.
func (tc *testCluster) mustChangeMembership(change func() MembershipReply) {
	tc.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last MembershipReply
	for time.Now().Before(deadline) {
		last = change()
		if last.Status == StatusOK {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	tc.t.Fatalf("membership change never succeeded: %+v", last)
}

// addNode boots a brand-new, empty node and plugs it into the fake network
// WITHOUT putting it in anyone's config — exactly like the orchestrator
// spawning a process before calling AddServer.
func (tc *testCluster) addNode(id string) {
	tc.dirs[id] = fmt.Sprintf("%s/%s", tc.t.TempDir(), id)
	tc.ids = append(tc.ids, id)
	// Bootstrap peers = just itself; the real config arrives with the first
	// snapshot/AppendEntries from the leader. It must not start elections
	// against the cluster meanwhile — and it can't: nobody is in its config
	// except itself, and it won't reach a majority of... well, 1. So give
	// it an empty bootstrap config: a node with no config never campaigns.
	tc.start(id, map[string]string{})
}

// Grow 3 → 4: the new server is caught up and participates in commitment.
func TestAddServer(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.waitForLeader(3 * time.Second)
	tc.submit("pre", "existing")

	tc.addNode("n4")
	leader := tc.waitForLeader(time.Second)
	tc.mustChangeMembership(func() MembershipReply {
		l := tc.waitForLeader(time.Second)
		return tc.rafts[l].AddServer("n4", "fake:n4")
	})
	leader = tc.waitForLeader(time.Second)

	// The new node must learn the data AND the membership.
	leader = tc.waitForLeader(time.Second)
	tc.waitApplied([]string{"n4"}, tc.commitIndex(leader), 5*time.Second)
	tc.requireSameValue([]string{"n4"}, "pre", "existing")

	rf := tc.rafts["n4"]
	rf.mu.Lock()
	_, inOwnConfig := rf.config["n4"]
	size := len(rf.config)
	rf.mu.Unlock()
	if !inOwnConfig || size != 4 {
		t.Fatalf("n4 config wrong: in=%v size=%d", inOwnConfig, size)
	}

	// Commitment now requires 3 of 4 — make sure writes still flow.
	tc.submit("post", "added")
	leader = tc.waitForLeader(time.Second)
	tc.waitApplied([]string{"n4"}, tc.commitIndex(leader), 5*time.Second)
	tc.requireSameValue([]string{"n4", leader}, "post", "added")
}

// Shrink 4 → 3 by removing a follower; the cluster keeps working and the
// removed node no longer counts toward majorities.
func TestRemoveFollower(t *testing.T) {
	tc := newTestCluster(t, 4)
	leader := tc.waitForLeader(3 * time.Second)

	var victim string
	for _, id := range tc.ids {
		if id != leader {
			victim = id
			break
		}
	}
	tc.mustChangeMembership(func() MembershipReply {
		l := tc.waitForLeader(time.Second)
		return tc.rafts[l].RemoveServer(victim)
	})
	leader = tc.waitForLeader(time.Second)
	// Orchestrator etiquette: kill the removed node so it cannot disturb
	// the cluster with vote requests it is no longer entitled to win.
	tc.crash(victim)

	tc.submit("still", "working")
	leader = tc.waitForLeader(time.Second)
	rf := tc.rafts[leader]
	rf.mu.Lock()
	size := len(rf.config)
	rf.mu.Unlock()
	if size != 3 {
		t.Fatalf("config size %d after removal, want 3", size)
	}
}

// The leader removing ITSELF: it must keep serving until the config entry
// commits, then step down; the survivors elect a new leader and continue.
func TestLeaderRemovesItself(t *testing.T) {
	tc := newTestCluster(t, 3)
	old := tc.waitForLeader(3 * time.Second)

	tc.mustChangeMembership(func() MembershipReply {
		return tc.rafts[old].RemoveServer(old)
	})

	// A new leader among the remaining two...
	deadline := time.Now().Add(5 * time.Second)
	var newLeader string
	for time.Now().Before(deadline) {
		rest := []string{}
		for _, id := range tc.ids {
			if id != old {
				rest = append(rest, id)
			}
		}
		if ls := tc.leadersAmong(rest); len(ls) == 1 {
			newLeader = ls[0]
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader == "" {
		t.Fatal("no new leader after self-removal")
	}
	tc.crash(old) // orchestrator etiquette again
	tc.submit("after", "self-removal")
}

// Guard b: a second membership change while the first is uncommitted must be
// refused. We freeze commitment by cutting the leader off from everyone,
// then sneak the first config change in locally.
func TestConcurrentConfigChangeRejected(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitForLeader(3 * time.Second)
	rf := tc.rafts[leader]

	// Let guard a settle first (the leader's no-op must commit), so the
	// rejection we test below is unambiguously guard b's.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rf.mu.Lock()
		settled := rf.commitIndex >= rf.noopIndex
		rf.mu.Unlock()
		if settled {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Manually append an (uncommittable, for now) config entry, simulating
	// a change in flight. configIndex now exceeds commitIndex.
	rf.mu.Lock()
	newCfg := map[string]string{}
	for k, v := range rf.config {
		newCfg[k] = v
	}
	newCfg["n9"] = "fake:n9"
	e := rf.log.append(LogEntry{Term: rf.currentTerm, Type: EntryConfig, Config: newCfg})
	rf.persistLocked()
	rf.setConfigLocked(e)
	rf.mu.Unlock()

	// Block replication so it CANNOT commit while we test the guard.
	tc.net.Disconnect(leader)

	r := rf.AddServer("n10", "fake:n10")
	if r.Status != "in_progress" && r.Status != StatusNotLeader {
		t.Fatalf("second concurrent change got %q, want in_progress (guard b)", r.Status)
	}
	tc.net.Reconnect(leader)
}

// Guard a: a leader that has not yet committed its own-term no-op must defer
// membership changes. We catch a fresh leader in that exact window by
// blocking its replication the moment it wins.
func TestConfigChangeNeedsOwnTermCommit(t *testing.T) {
	tc := newTestCluster(t, 3)
	old := tc.waitForLeader(3 * time.Second)

	// Force a fresh election, but partition the about-to-be leader so its
	// no-op cannot commit.
	tc.crash(old)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		// Find a candidate that just became leader.
		for _, id := range tc.ids {
			if id == old {
				continue
			}
			rf := tc.rafts[id]
			rf.mu.Lock()
			isNewLeader := rf.role == Leader && rf.commitIndex < rf.noopIndex
			rf.mu.Unlock()
			if isNewLeader {
				tc.net.Disconnect(id) // freeze it mid-honeymoon
				r := rf.AddServer("n9", "fake:n9")
				if r.Status != "retry" && r.Status != StatusNotLeader {
					t.Fatalf("guard a: got %q, want retry/not_leader", r.Status)
				}
				tc.net.Reconnect(id)
				return
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Skip("never caught a leader inside the pre-no-op-commit window (timing)")
}
