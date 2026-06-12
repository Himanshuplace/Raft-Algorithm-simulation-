// raft_election_test.go — leader election (§5.2) under increasing adversity.
package raft

import (
	"testing"
	"time"
)

// A fresh, quiet cluster elects exactly one leader, and the term stays put
// once it has (no gratuitous elections while the leader is healthy).
func TestInitialElection(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitForLeader(3 * time.Second)
	termBefore := tc.term(leader)

	// Several election timeouts of calm: heartbeats must be suppressing
	// new candidacies. A rising term here means the timing is broken.
	time.Sleep(4 * tc.opts.ElectionTimeoutMax)
	if got := tc.term(leader); got != termBefore {
		t.Fatalf("term moved %d → %d with a healthy leader", termBefore, got)
	}
	if l := tc.waitForLeader(time.Second); l != leader {
		t.Fatalf("leadership changed %s → %s without any failure", leader, l)
	}
}

// Kill the leader: the survivors must elect a replacement in a higher term.
// Restart the old leader: it must rejoin as a FOLLOWER (its term is stale).
func TestReElectionAfterLeaderCrash(t *testing.T) {
	tc := newTestCluster(t, 3)
	old := tc.waitForLeader(3 * time.Second)
	oldTerm := tc.term(old)

	tc.crash(old)
	newLeader := tc.waitForLeader(3 * time.Second)
	if newLeader == old {
		t.Fatalf("dead node %s 'won' the election", old)
	}
	if tc.term(newLeader) <= oldTerm {
		t.Fatalf("new leader's term %d not above old term %d", tc.term(newLeader), oldTerm)
	}

	tc.restart(old, tc.peersMap())
	time.Sleep(2 * tc.opts.ElectionTimeoutMax) // give it time to hear heartbeats
	rf := tc.rafts[old]
	rf.mu.Lock()
	role := rf.role
	rf.mu.Unlock()
	if role != Follower {
		t.Fatalf("restarted ex-leader is %s, want follower", role)
	}
}

// A minority partition must NEVER elect: 2 nodes of 5 lack a majority, so
// the isolated pair just climbs terms futilely while the majority side keeps
// a real leader. This is THE no-split-brain test.
func TestNoElectionWithoutMajority(t *testing.T) {
	tc := newTestCluster(t, 5)
	leader := tc.waitForLeader(3 * time.Second)

	// Put the current leader on the MAJORITY side: a leader stranded in the
	// minority would keep its (now stale) role — that holdover is a separate
	// phenomenon, demonstrated by the stale-leader scenario. Here we test
	// that the minority cannot ELECT anyone.
	minority := []string{}
	majority := []string{leader}
	for _, id := range tc.ids {
		if id == leader {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}
	tc.net.Partition(minority, majority)

	time.Sleep(5 * tc.opts.ElectionTimeoutMax) // plenty of failed-election rounds

	if ls := tc.leadersAmong(minority); len(ls) > 0 {
		t.Fatalf("minority side elected %v — split brain!", ls)
	}
	if ls := tc.leadersAmong(majority); len(ls) != 1 {
		t.Fatalf("majority side has %d leaders (%v), want exactly 1", len(ls), ls)
	}

	// Heal: one cluster, one leader, one (max) term again.
	tc.net.Heal()
	tc.waitForLeader(3 * time.Second)
}

// Split votes (even-sized cluster = maximal tie risk) must resolve: term++
// plus fresh randomized timeouts eventually crowns someone (§5.2's point).
func TestSplitVoteEventuallyResolves(t *testing.T) {
	tc := newTestCluster(t, 4)
	tc.waitForLeader(5 * time.Second)

	// Force several simultaneous re-elections by repeatedly isolating the
	// leader just long enough for everyone else to time out together.
	for i := 0; i < 3; i++ {
		leader := tc.waitForLeader(5 * time.Second)
		tc.net.Disconnect(leader)
		time.Sleep(tc.opts.ElectionTimeoutMax)
		tc.net.Reconnect(leader)
	}
	tc.waitForLeader(5 * time.Second) // liveness despite the abuse
}

// Election Safety (Figure 3): at most one leader PER TERM, checked while
// deliberately churning leadership.
func TestAtMostOneLeaderPerTerm(t *testing.T) {
	tc := newTestCluster(t, 3)
	leadersByTerm := map[uint64]string{}

	check := func() {
		for _, id := range tc.ids {
			rf := tc.rafts[id]
			rf.mu.Lock()
			if !rf.dead && rf.role == Leader {
				if prev, seen := leadersByTerm[rf.currentTerm]; seen && prev != id {
					rf.mu.Unlock()
					t.Fatalf("term %d has two leaders: %s and %s", rf.currentTerm, prev, id)
				}
				leadersByTerm[rf.currentTerm] = id
			}
			rf.mu.Unlock()
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	churn := time.Now()
	for time.Now().Before(deadline) {
		check()
		if time.Since(churn) > 400*time.Millisecond { // periodically depose the leader
			if ls := tc.leadersAmong(tc.ids); len(ls) == 1 {
				tc.net.Disconnect(ls[0])
				go func(id string) { // reconnect shortly after, while checks continue
					time.Sleep(300 * time.Millisecond)
					tc.net.Reconnect(id)
				}(ls[0])
			}
			churn = time.Now()
		}
		time.Sleep(10 * time.Millisecond)
	}
}
