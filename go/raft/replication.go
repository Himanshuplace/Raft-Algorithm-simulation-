// replication.go — log replication (§5.3): the leader's per-peer replicator
// goroutines, the follower's AppendEntries handler, conflict fast-backoff,
// and the commit rule (including the famous Figure 8 restriction).
//
// Data flow, end to end:
//
//	client → Submit() appends locally → triggerReplication wakes replicators
//	→ each replicator sends AppendEntries with everything from nextIndex on
//	→ follower checks Log Matching, appends, persists, replies success
//	→ leader advances matchIndex → maybeAdvanceCommit finds a majority match
//	→ commitIndex moves → applyCond wakes the applier → KV apply → client reply
package raft

import "time"

// ─────────────────────────── Leader side ───────────────────────────

// startReplicatorLocked launches the dedicated goroutine that keeps ONE peer
// caught up. One goroutine per peer means a slow peer never delays a fast
// one. Idempotent: a live replicator for this peer is left alone (its trigger
// channel still being registered is the liveness signal).
func (rf *Raft) startReplicatorLocked(peer string) {
	if _, running := rf.replTrigger[peer]; running {
		return
	}
	trigger := make(chan struct{}, 1) // capacity 1: a kick while kicked is a no-op
	rf.replTrigger[peer] = trigger
	go rf.replicator(peer, trigger)
}

// triggerReplicationLocked kicks every replicator NOW (non-blocking) — called
// when new entries are appended or leadership changes. Without a kick a new
// entry would wait up to a full heartbeat interval to start replicating.
func (rf *Raft) triggerReplicationLocked() {
	for _, ch := range rf.replTrigger {
		select {
		case ch <- struct{}{}:
		default: // already kicked; one pending kick is all it needs
		}
	}
}

// replicator is the per-peer send loop. Each iteration sends at most one RPC
// (AppendEntries or InstallSnapshot), then sleeps until kicked or until the
// heartbeat interval forces a send anyway — an empty AppendEntries IS the
// heartbeat; there is no separate heartbeat code path.
func (rf *Raft) replicator(peer string, trigger chan struct{}) {
	for {
		rf.mu.Lock()
		_, peerStillIn := rf.config[peer]
		if rf.dead || rf.role != Leader || !peerStillIn {
			// Deregister: lets a future becomeLeader start a fresh one.
			delete(rf.replTrigger, peer)
			rf.mu.Unlock()
			return
		}
		addr := rf.config[peer]

		if rf.nextIndex[peer] <= rf.log.lastIncludedIndex {
			// The entries this peer needs are compacted away — the log can
			// no longer help; only a full snapshot can (§7).
			rf.mu.Unlock()
			rf.sendSnapshotTo(peer, addr) // snapshot.go
		} else {
			rf.mu.Unlock()
			rf.sendAppendTo(peer, addr)
		}

		select {
		case <-trigger: // new entries / leadership change / shutdown
		case <-time.After(rf.opts.HeartbeatInterval): // heartbeat deadline
		}
	}
}

// sendAppendTo builds and sends one AppendEntries to one peer, then processes
// the reply. Demonstrates the lock discipline in its purest form:
// lock(copy args) → unlock → send → lock(REVALIDATE, act) → unlock.
func (rf *Raft) sendAppendTo(peer, addr string) {
	rf.mu.Lock()
	if rf.role != Leader || rf.dead {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	next := rf.nextIndex[peer]
	prevIndex := next - 1
	prevTerm, ok := rf.log.termAt(prevIndex)
	if !ok {
		// prevIndex was compacted between our caller's check and now; the
		// next replicator iteration will take the snapshot path.
		rf.mu.Unlock()
		return
	}
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     rf.id,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      rf.log.sliceFrom(next), // copies; safe to use unlocked
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	if !rf.sendRPC(peer, addr, MsgAppendEntries, &args, &reply) {
		return // silence — the heartbeat timer retries for us
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	// ── REVALIDATE ──
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term, "") // we are yesterday's leader
		return
	}
	if rf.role != Leader || rf.currentTerm != term {
		return // stale reply from a previous reign; meaningless now
	}

	if reply.Success {
		// Compute from the ARGS we actually sent, never from current state:
		// the log may have grown since, and this reply says nothing about
		// entries we did not send.
		newMatch := args.PrevLogIndex + uint64(len(args.Entries))
		if newMatch > rf.matchIndex[peer] { // out-of-order replies must not regress it
			rf.matchIndex[peer] = newMatch
		}
		rf.nextIndex[peer] = newMatch + 1
		if len(args.Entries) > 0 {
			rf.trace("append_ok", peer+" accepted "+itoa(uint64(len(args.Entries)))+" entries, match="+itoa(newMatch), &TraceRPC{Dir: "recv", Peer: peer, Type: MsgAppendEntries})
		}
		rf.maybeAdvanceCommitLocked()
		return
	}

	// Rejected: the Log Matching check failed at prevIndex. Walk nextIndex
	// back using the follower's conflict hints (end of §5.3) — skipping a
	// whole term per round-trip instead of one entry:
	switch {
	case reply.ConflictTerm == 0:
		// Follower's log is simply too short; jump to its end.
		rf.nextIndex[peer] = maxU64(1, reply.ConflictIndex)
	default:
		if last, have := rf.log.lastIndexOfTerm(reply.ConflictTerm); have {
			// We DO have entries of the conflicting term: they agree up to
			// our last entry of that term; try just after it.
			rf.nextIndex[peer] = last + 1
		} else {
			// We have nothing of that term: the follower's whole run of
			// that term is wrong; skip it all.
			rf.nextIndex[peer] = maxU64(1, reply.ConflictIndex)
		}
	}
	rf.trace("append_reject", peer+" rejected @prev="+itoa(args.PrevLogIndex)+"; backing off nextIndex to "+itoa(rf.nextIndex[peer]), &TraceRPC{Dir: "recv", Peer: peer, Type: MsgAppendEntries})
	rf.triggerReplicationLocked() // retry immediately, don't wait a heartbeat
}

// maybeAdvanceCommitLocked is the commit rule (§5.3 + §5.4.2). An entry N is
// committed when a majority of the CURRENT config stores it — with the
// crucial Figure 8 restriction: the leader only counts replicas for entries
// of ITS OWN term. Older-term entries become committed implicitly, shielded
// by an own-term entry above them (that is what the no-op is for).
func (rf *Raft) maybeAdvanceCommitLocked() {
	if rf.role != Leader {
		return
	}
	majority := len(rf.config)/2 + 1

	for n := rf.log.lastIndex(); n > rf.commitIndex; n-- {
		t, ok := rf.log.termAt(n)
		if !ok || t != rf.currentTerm {
			// Figure 8: an old-term entry on a majority can STILL be
			// overwritten by a new leader. Counting it would un-commit data.
			break // everything below n is older still — stop scanning
		}
		count := 0
		if _, selfIn := rf.config[rf.id]; selfIn {
			count = 1 // our own log always "matches" itself
		}
		for peer := range rf.config {
			if peer != rf.id && rf.matchIndex[peer] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			rf.trace("commit_advance", "commitIndex → "+itoa(n)+" ("+itoa(uint64(count))+"/"+itoa(uint64(len(rf.config)))+" replicas)", nil)
			rf.applyCond.Signal()         // wake the applier
			rf.triggerReplicationLocked() // followers learn commitIndex via next AppendEntries
			return
		}
	}
}

// ─────────────────────────── Follower side ───────────────────────────

// HandleAppendEntries is the receiver implementation from Figure 2, plus the
// conflict-hint computation. This single handler serves both heartbeats and
// real replication — an empty Entries just means "nothing new, but check
// consistency and advance your commitIndex".
func (rf *Raft) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead {
		return &AppendEntriesReply{Term: rf.currentTerm, Success: false}
	}

	// 1. Stale leader from an old term: reject; our term teaches it to retire.
	if args.Term < rf.currentTerm {
		rf.trace("append_reject", "rejected AppendEntries from stale leader "+args.LeaderID+" (term "+itoa(args.Term)+" < "+itoa(rf.currentTerm)+")", &TraceRPC{Dir: "recv", Peer: args.LeaderID, Type: MsgAppendEntries})
		return &AppendEntriesReply{Term: rf.currentTerm, Success: false}
	}

	// A valid AppendEntries means args.LeaderID won term args.Term. Whatever
	// we were (candidate of the same term, leader of an older one): follow.
	// Election Safety guarantees we can't be leader of args.Term ourselves.
	if args.Term > rf.currentTerm || rf.role != Follower {
		rf.becomeFollowerLocked(args.Term, args.LeaderID)
	}
	rf.leaderHint = args.LeaderID
	rf.resetElectionTimerLocked() // heard from the legitimate leader = timer reset

	// 2. Log Matching check: do we hold the entry just before the new ones,
	// with the right term? This single check inductively guarantees our
	// whole prefix matches the leader's (§5.3, Log Matching Property).
	prevTerm, havePrev := rf.log.termAt(args.PrevLogIndex)
	if args.PrevLogIndex > rf.log.lastIndex() {
		// Our log is too short to even check. Hint: "start at my end".
		reply := &AppendEntriesReply{Term: rf.currentTerm, Success: false, ConflictIndex: rf.log.lastIndex() + 1, ConflictTerm: 0}
		rf.trace("append_reject", "log too short for prev="+itoa(args.PrevLogIndex)+" (mine ends @"+itoa(rf.log.lastIndex())+")", &TraceRPC{Dir: "recv", Peer: args.LeaderID, Type: MsgAppendEntries})
		return reply
	}
	if havePrev && prevTerm != args.PrevLogTerm {
		// We HAVE index prevLogIndex but from the wrong term — divergence.
		// Hint at the first index of our wrong term so the leader can leap
		// over the entire run of it.
		ci, _ := rf.log.firstIndexOfTerm(prevTerm)
		reply := &AppendEntriesReply{Term: rf.currentTerm, Success: false, ConflictIndex: ci, ConflictTerm: prevTerm}
		rf.trace("append_reject", "term mismatch @"+itoa(args.PrevLogIndex)+": mine t"+itoa(prevTerm)+" vs leader t"+itoa(args.PrevLogTerm), &TraceRPC{Dir: "recv", Peer: args.LeaderID, Type: MsgAppendEntries})
		return reply
	}
	if !havePrev {
		// prevLogIndex sits below our snapshot: those entries are committed
		// and immutable, so they trivially match. (Possible after a leader
		// retries an old send across our InstallSnapshot.) Entries below the
		// boundary are skipped by the loop below.
		_ = havePrev
	}

	// 3+4. Walk the incoming entries: skip what we already have, truncate at
	// the first real conflict, append the rest. NOTE we must NOT blindly
	// truncate at prevLogIndex+1 — a stale duplicated AppendEntries must not
	// chop off newer entries we already acknowledged to this same leader
	// ("if an existing entry conflicts" is conditional for a reason).
	appended := 0
	for _, e := range args.Entries {
		if e.Index <= rf.log.lastIncludedIndex {
			continue // already folded into our snapshot
		}
		if e.Index <= rf.log.lastIndex() {
			ours, _ := rf.log.termAt(e.Index)
			if ours == e.Term {
				continue // already have exactly this entry
			}
			// Conflict: ours is from a dead branch. Everything from here on
			// was never committed (committed entries can't conflict — Leader
			// Completeness), so deleting it loses nothing durable.
			rf.trace("log_truncate", "truncating my log from "+itoa(e.Index)+" (my t"+itoa(ours)+" ≠ leader t"+itoa(e.Term)+")", nil)
			rf.log.truncateFrom(e.Index)
			rf.recomputeConfigLocked() // a config entry may have been truncated!
		}
		entry := e // value copy
		rf.log.entries = append(rf.log.entries, entry)
		appended++
		if entry.Type == EntryConfig {
			// Membership takes effect at APPEND, not commit (dissertation §4.1).
			rf.setConfigLocked(entry)
		}
	}
	if appended > 0 {
		rf.persistLocked() // durable before we acknowledge — the ack is a promise
		rf.trace("log_append", "appended "+itoa(uint64(appended))+" entries from "+args.LeaderID+", log now ends @"+itoa(rf.log.lastIndex()), nil)
	}

	// 5. Adopt the leader's commitIndex — capped by what we actually hold
	// (we may have received an old prefix of a longer log).
	if args.LeaderCommit > rf.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		rf.commitIndex = minU64(args.LeaderCommit, maxU64(lastNew, rf.commitIndex))
		rf.trace("commit_advance", "follower commitIndex → "+itoa(rf.commitIndex)+" (leaderCommit="+itoa(args.LeaderCommit)+")", nil)
		rf.applyCond.Signal()
	}

	return &AppendEntriesReply{Term: rf.currentTerm, Success: true}
}

func minU64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
