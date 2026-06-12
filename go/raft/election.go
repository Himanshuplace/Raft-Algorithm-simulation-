// election.go — leader election (§5.2) and the §5.4.1 voting restriction.
//
// The lifecycle: the ticker (raft.go) notices silence and calls
// startElectionLocked → we become candidate, vote for ourselves, and fire a
// RequestVote at every peer in parallel → each reply is counted under the
// lock → a majority makes us leader; a higher term makes us follower; a
// timeout just lets the NEXT election (new term, new randomness) try again.
package raft

import "encoding/json"

// sendRPC is the single choke point for every outbound node-to-node RPC.
// It enforces the firewall (simulated partitions), does the JSON envelope
// plumbing, and traces the send. MUST be called WITHOUT rf.mu held — this is
// the slow network part.
func (rf *Raft) sendRPC(peer, addr, msgType string, args any, reply any) bool {
	// Firewall check: a partition means our packets to that peer vanish.
	rf.mu.Lock()
	if rf.blockedPeers[peer] {
		rf.trace("rpc_dropped", msgType+" to "+peer+" dropped by firewall (partition)", &TraceRPC{Dir: "drop", Peer: peer, Type: msgType})
		rf.mu.Unlock()
		return false
	}
	rf.trace("rpc_send", msgType+" → "+peer, &TraceRPC{Dir: "send", Peer: peer, Type: msgType})
	rf.mu.Unlock()

	body, err := json.Marshal(args)
	if err != nil {
		return false
	}
	resp, err := rf.transport.Send(peer, addr, &Envelope{Type: msgType, From: rf.id, Body: body})
	if err != nil || !resp.OK {
		// The paper's model: a lost/failed RPC is just silence. Raft needs no
		// error handling here — retries are built into the protocol itself
		// (the next heartbeat, the next election).
		return false
	}
	return json.Unmarshal(resp.Body, reply) == nil
}

// startElectionLocked converts to candidate and solicits votes (§5.2).
// Called by the ticker with rf.mu HELD; the actual sends happen in spawned
// goroutines that take the lock themselves.
func (rf *Raft) startElectionLocked() {
	// "To begin an election, a follower increments its current term and
	// transitions to candidate state. It then votes for itself."
	rf.role = Candidate
	rf.currentTerm++
	rf.votedFor = rf.id
	rf.persistLocked() // the vote must survive a crash — see persist.go
	rf.resetElectionTimerLocked()

	term := rf.currentTerm // capture: replies for OLDER terms must be ignored
	args := RequestVoteArgs{
		Term:        term,
		CandidateID: rf.id,
		// Our log credentials, for the voter's §5.4.1 up-to-date check.
		LastLogIndex: rf.log.lastIndex(),
		LastLogTerm:  rf.log.lastTerm(),
	}

	rf.trace("become_candidate", "candidate for term "+itoa(term)+" (lastLog="+itoa(args.LastLogIndex)+"/t"+itoa(args.LastLogTerm)+")", nil)

	// Tally votes in this closure's variables, guarded by rf.mu. Each
	// election gets its own tally — a straggling reply from an older
	// election can't pollute this one because of the term checks below.
	votes := 1 // ourselves
	majority := len(rf.config)/2 + 1

	for peer, addr := range rf.config {
		if peer == rf.id {
			continue
		}
		go func(peer, addr string) {
			var reply RequestVoteReply
			if !rf.sendRPC(peer, addr, MsgRequestVote, &args, &reply) {
				return // silence; maybe the next election reaches them
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// ── REVALIDATE: the world may have changed during the send ──
			if reply.Term > rf.currentTerm {
				// Someone lives in a later term: our candidacy is obsolete.
				rf.becomeFollowerLocked(reply.Term, "")
				return
			}
			if rf.role != Candidate || rf.currentTerm != term {
				return // this election already ended (won, lost, or superseded)
			}
			if reply.VoteGranted {
				votes++
				rf.trace("vote_granted", "vote from "+peer+": "+itoa(uint64(votes))+"/"+itoa(uint64(majority))+" needed", &TraceRPC{Dir: "recv", Peer: peer, Type: MsgRequestVote})
				if votes == majority { // == not >=: become leader exactly once
					rf.becomeLeaderLocked()
				}
			} else {
				rf.trace("vote_denied", peer+" denied vote for term "+itoa(term), &TraceRPC{Dir: "recv", Peer: peer, Type: MsgRequestVote})
			}
		}(peer, addr)
	}
	// No "election timeout" handling here: if we never reach a majority the
	// ticker fires again, term++ and fresh randomness — that IS the retry.
}

// HandleRequestVote is the voter's side (Figure 2, RequestVote receiver).
// Two gates decide everything:
//
//	gate 1 (term/one-vote): only one vote per term, first come first served —
//	        this is what makes two leaders in one term impossible.
//	gate 2 (§5.4.1 up-to-date): never vote for a candidate whose log is
//	        behind ours — this is what guarantees an elected leader already
//	        holds every committed entry (the Leader Completeness property).
func (rf *Raft) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.dead {
		return &RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}
	}

	rf.trace("rpc_recv", "RequestVote ← "+args.CandidateID+" (term "+itoa(args.Term)+")", &TraceRPC{Dir: "recv", Peer: args.CandidateID, Type: MsgRequestVote})

	// Stale candidate from an old term: reject, tell it the news.
	if args.Term < rf.currentTerm {
		rf.trace("vote_denied", "denied "+args.CandidateID+": its term "+itoa(args.Term)+" < ours "+itoa(rf.currentTerm), nil)
		return &RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}
	}
	// Newer term: adopt it FIRST (and clear votedFor — new term, new vote),
	// whatever we were doing. We may then still deny the vote on log grounds.
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term, "")
	}

	// Gate 2 — "at least as up-to-date" (§5.4.1): compare last terms, then
	// lengths. The voter's log is the electorate's memory: a majority voting
	// this way means every committed entry is present on any winner.
	ourLastTerm := rf.log.lastTerm()
	upToDate := args.LastLogTerm > ourLastTerm ||
		(args.LastLogTerm == ourLastTerm && args.LastLogIndex >= rf.log.lastIndex())

	// Gate 1 — one vote per term ("" = not voted; repeat grant to the same
	// candidate is idempotent, so a duplicated RPC does no harm).
	canVote := rf.votedFor == "" || rf.votedFor == args.CandidateID

	if canVote && upToDate {
		rf.votedFor = args.CandidateID
		rf.persistLocked() // crash-forget-revote would elect two leaders!
		// Granting a vote IS one of the three legal timer resets: we just
		// promised this candidate a chance to win; give it time to.
		rf.resetElectionTimerLocked()
		rf.trace("vote_granted", "GRANTED vote to "+args.CandidateID+" for term "+itoa(rf.currentTerm), nil)
		return &RequestVoteReply{Term: rf.currentTerm, VoteGranted: true}
	}

	why := "already voted for " + orNone(rf.votedFor) + " this term"
	if !upToDate {
		why = "candidate log (" + itoa(args.LastLogIndex) + "/t" + itoa(args.LastLogTerm) + ") behind ours (" + itoa(rf.log.lastIndex()) + "/t" + itoa(ourLastTerm) + ")"
	}
	rf.trace("vote_denied", "denied "+args.CandidateID+": "+why, nil)
	return &RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}
}
