// election.rs — leader election (§5.2) and the §5.4.1 voting restriction.
//
// The lifecycle: the ticker (raft.rs) notices silence and calls
// start_election_locked → we become candidate, vote for ourselves, and fire a
// RequestVote at every peer in parallel → each reply is counted under the
// lock → a majority makes us leader; a higher term makes us follower; a
// timeout just lets the NEXT election (new term, new randomness) try again.

use crate::messages::*;
use crate::raft::{or_none, Raft, RaftState, CANDIDATE, LEADER};
use crate::trace::TraceRpc;
use crate::trace;
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::{Arc, Mutex};

impl Raft {
    // send_rpc is the single choke point for every outbound node-to-node RPC.
    // It enforces the firewall (simulated partitions), does the JSON envelope
    // plumbing, and traces the send. MUST be called WITHOUT the state lock held
    // — this is the slow network part.
    //
    // Cross-language note: Go uses `any` + json.Marshal/Unmarshal; we use serde
    // generics (Serialize for args, DeserializeOwned for the reply). Returns
    // Some(reply) on success, None on any failure — Raft treats every failure
    // as silence, per the paper.
    pub fn send_rpc<A: Serialize, R: DeserializeOwned>(
        &self,
        peer: &str,
        addr: &str,
        msg_type: &str,
        args: &A,
    ) -> Option<R> {
        // Firewall check: a partition means our packets to that peer vanish.
        {
            let st = self.inner.lock().unwrap();
            if st.blocked_peers.get(peer).copied().unwrap_or(false) {
                let m = format!("{} to {} dropped by firewall (partition)", msg_type, peer);
                trace!(
                    self,
                    &st,
                    "rpc_dropped",
                    m,
                    Some(TraceRpc {
                        dir: "drop".to_string(),
                        peer: peer.to_string(),
                        typ: msg_type.to_string(),
                    })
                );
                return None;
            }
            let m = format!("{} → {}", msg_type, peer);
            trace!(
                self,
                &st,
                "rpc_send",
                m,
                Some(TraceRpc {
                    dir: "send".to_string(),
                    peer: peer.to_string(),
                    typ: msg_type.to_string(),
                })
            );
            // guard drops here, releasing the lock before the network send
        }

        let body = serde_json::to_value(args).ok()?;
        let env = Envelope {
            typ: msg_type.to_string(),
            from: self.id.clone(),
            body,
        };
        let resp = self.transport.send(peer, addr, &env).ok()?;
        if !resp.ok {
            // The paper's model: a lost/failed RPC is just silence. Raft needs
            // no error handling here — retries are built into the protocol
            // itself (the next heartbeat, the next election).
            return None;
        }
        let body = resp.body?;
        serde_json::from_value::<R>(body).ok()
    }

    // start_election_locked converts to candidate and solicits votes (§5.2).
    // Called by the ticker with the state lock HELD; the actual sends happen in
    // spawned threads that take the lock themselves.
    pub fn start_election_locked(self: &Arc<Self>, st: &mut RaftState) {
        // "To begin an election, a follower increments its current term and
        // transitions to candidate state. It then votes for itself."
        st.role = CANDIDATE.to_string();
        st.current_term += 1;
        st.voted_for = self.id.clone();
        self.persist_locked(st); // the vote must survive a crash — see persist.rs
        self.reset_election_timer_locked(st);

        let term = st.current_term; // capture: replies for OLDER terms must be ignored
        let args = RequestVoteArgs {
            term,
            candidate_id: self.id.clone(),
            // Our log credentials, for the voter's §5.4.1 up-to-date check.
            last_log_index: st.log.last_index(),
            last_log_term: st.log.last_term(),
        };

        let m = format!(
            "candidate for term {} (lastLog={}/t{})",
            term, args.last_log_index, args.last_log_term
        );
        trace!(self.as_ref(), st, "become_candidate", m);

        // Tally votes in this shared counter, guarded by its own Mutex. Each
        // election gets its own tally — a straggling reply from an older
        // election can't pollute this one because of the term checks below.
        //
        // Cross-language note: Go counts in a closure variable guarded by rf.mu.
        // We could do the same, but a dedicated Arc<Mutex<i64>> shared by the
        // vote-sender threads is cleaner and avoids holding rf.mu just to count.
        let votes = Arc::new(Mutex::new(1i64)); // ourselves
        let majority = (st.config.len() / 2 + 1) as i64;

        let peers: Vec<(String, String)> = st
            .config
            .iter()
            .filter(|(p, _)| *p != &self.id)
            .map(|(p, a)| (p.clone(), a.clone()))
            .collect();

        for (peer, addr) in peers {
            let rf = Arc::clone(self);
            let args = args.clone();
            let votes = Arc::clone(&votes);
            // Short-lived vote-sender thread (Go: `go func(peer,addr){...}`).
            std::thread::spawn(move || {
                let reply: RequestVoteReply =
                    match rf.send_rpc(&peer, &addr, MSG_REQUEST_VOTE, &args) {
                        Some(r) => r,
                        None => return, // silence; maybe the next election reaches them
                    };

                let mut st = rf.inner.lock().unwrap();

                // ── REVALIDATE: the world may have changed during the send ──
                if reply.term > st.current_term {
                    // Someone lives in a later term: our candidacy is obsolete.
                    rf.become_follower_locked(&mut st, reply.term, "");
                    return;
                }
                if st.role != CANDIDATE || st.current_term != term {
                    return; // this election already ended (won, lost, or superseded)
                }
                if reply.vote_granted {
                    let mut v = votes.lock().unwrap();
                    *v += 1;
                    let cur = *v;
                    drop(v);
                    let m = format!(
                        "vote from {}: {}/{} needed",
                        peer, cur, majority
                    );
                    trace!(
                        rf.as_ref(),
                        &st,
                        "vote_granted",
                        m,
                        Some(TraceRpc {
                            dir: "recv".to_string(),
                            peer: peer.clone(),
                            typ: MSG_REQUEST_VOTE.to_string(),
                        })
                    );
                    if cur == majority {
                        // == not >=: become leader exactly once.
                        rf.become_leader_locked(&mut st);
                    }
                } else {
                    let m = format!("{} denied vote for term {}", peer, term);
                    trace!(
                        rf.as_ref(),
                        &st,
                        "vote_denied",
                        m,
                        Some(TraceRpc {
                            dir: "recv".to_string(),
                            peer: peer.clone(),
                            typ: MSG_REQUEST_VOTE.to_string(),
                        })
                    );
                }
            });
        }
        // No "election timeout" handling here: if we never reach a majority the
        // ticker fires again, term++ and fresh randomness — that IS the retry.
    }

    // handle_request_vote is the voter's side (Figure 2, RequestVote receiver).
    // Two gates decide everything:
    //
    //   gate 1 (term/one-vote): only one vote per term, first come first served
    //           — this is what makes two leaders in one term impossible.
    //   gate 2 (§5.4.1 up-to-date): never vote for a candidate whose log is
    //           behind ours — this is what guarantees an elected leader already
    //           holds every committed entry (the Leader Completeness property).
    pub fn handle_request_vote(&self, args: &RequestVoteArgs) -> RequestVoteReply {
        let mut st = self.inner.lock().unwrap();
        if st.dead {
            return RequestVoteReply {
                term: st.current_term,
                vote_granted: false,
            };
        }

        let m = format!(
            "RequestVote ← {} (term {})",
            args.candidate_id, args.term
        );
        trace!(
            self,
            &st,
            "rpc_recv",
            m,
            Some(TraceRpc {
                dir: "recv".to_string(),
                peer: args.candidate_id.clone(),
                typ: MSG_REQUEST_VOTE.to_string(),
            })
        );

        // Stale candidate from an old term: reject, tell it the news.
        if args.term < st.current_term {
            let m = format!(
                "denied {}: its term {} < ours {}",
                args.candidate_id, args.term, st.current_term
            );
            trace!(self, &st, "vote_denied", m);
            return RequestVoteReply {
                term: st.current_term,
                vote_granted: false,
            };
        }
        // Newer term: adopt it FIRST (and clear votedFor — new term, new vote),
        // whatever we were doing. We may then still deny the vote on log grounds.
        if args.term > st.current_term {
            self.become_follower_locked(&mut st, args.term, "");
        }

        // Gate 2 — "at least as up-to-date" (§5.4.1): compare last terms, then
        // lengths. The voter's log is the electorate's memory: a majority voting
        // this way means every committed entry is present on any winner.
        let our_last_term = st.log.last_term();
        let up_to_date = args.last_log_term > our_last_term
            || (args.last_log_term == our_last_term && args.last_log_index >= st.log.last_index());

        // Gate 1 — one vote per term ("" = not voted; repeat grant to the same
        // candidate is idempotent, so a duplicated RPC does no harm).
        let can_vote = st.voted_for.is_empty() || st.voted_for == args.candidate_id;

        if can_vote && up_to_date {
            st.voted_for = args.candidate_id.clone();
            self.persist_locked(&mut st); // crash-forget-revote would elect two leaders!
                                          // Granting a vote IS one of the three legal timer resets: we just
                                          // promised this candidate a chance to win; give it time to.
            self.reset_election_timer_locked(&mut st);
            let m = format!(
                "GRANTED vote to {} for term {}",
                args.candidate_id, st.current_term
            );
            trace!(self, &st, "vote_granted", m);
            return RequestVoteReply {
                term: st.current_term,
                vote_granted: true,
            };
        }

        let mut why = format!("already voted for {} this term", or_none(&st.voted_for));
        if !up_to_date {
            why = format!(
                "candidate log ({}/t{}) behind ours ({}/t{})",
                args.last_log_index,
                args.last_log_term,
                st.log.last_index(),
                our_last_term
            );
        }
        let m = format!("denied {}: {}", args.candidate_id, why);
        trace!(self, &st, "vote_denied", m);
        RequestVoteReply {
            term: st.current_term,
            vote_granted: false,
        }
    }
}
