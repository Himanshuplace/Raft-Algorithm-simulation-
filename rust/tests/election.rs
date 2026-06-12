// tests/election.rs — leader election (§5.2) under increasing adversity.
// Twin of go/raft/raft_election_test.go.

mod common;

use common::TestCluster;
use raftsim::raft::{FOLLOWER, LEADER};
use std::time::Duration;

// A fresh, quiet cluster elects exactly one leader, and the term stays put once
// it has (no gratuitous elections while the leader is healthy).
#[test]
fn initial_election() {
    let tc = TestCluster::new(3);
    let leader = tc.wait_for_leader(Duration::from_secs(3));
    let term_before = tc.term(&leader);

    // Several election timeouts of calm: heartbeats must be suppressing new
    // candidacies. A rising term here means the timing is broken.
    std::thread::sleep(4 * tc.opts.election_timeout_max);
    let got = tc.term(&leader);
    assert_eq!(got, term_before, "term moved {} → {} with a healthy leader", term_before, got);
    let l = tc.wait_for_leader(Duration::from_secs(1));
    assert_eq!(l, leader, "leadership changed {} → {} without any failure", leader, l);
}

// Kill the leader: the survivors must elect a replacement in a higher term.
// Restart the old leader: it must rejoin as a FOLLOWER (its term is stale).
#[test]
fn re_election_after_leader_crash() {
    let mut tc = TestCluster::new(3);
    let old = tc.wait_for_leader(Duration::from_secs(3));
    let old_term = tc.term(&old);

    tc.crash(&old);
    let new_leader = tc.wait_for_leader(Duration::from_secs(3));
    assert_ne!(new_leader, old, "dead node {} 'won' the election", old);
    assert!(
        tc.term(&new_leader) > old_term,
        "new leader's term {} not above old term {}",
        tc.term(&new_leader),
        old_term
    );

    let peers = tc.peers_map();
    tc.restart(&old, &peers);
    std::thread::sleep(2 * tc.opts.election_timeout_max); // give it time to hear heartbeats
    let role = tc.rafts[&old].inner.lock().unwrap().role.clone();
    assert_eq!(role, FOLLOWER, "restarted ex-leader is {}, want follower", role);
}

// A minority partition must NEVER elect: 2 nodes of 5 lack a majority, so the
// isolated pair just climbs terms futilely while the majority side keeps a real
// leader. This is THE no-split-brain test.
#[test]
fn no_election_without_majority() {
    let tc = TestCluster::new(5);
    let leader = tc.wait_for_leader(Duration::from_secs(3));

    // Put the current leader on the MAJORITY side: a leader stranded in the
    // minority would keep its (now stale) role — that holdover is a separate
    // phenomenon, demonstrated by the stale-leader scenario. Here we test that
    // the minority cannot ELECT anyone.
    let mut minority: Vec<String> = Vec::new();
    let mut majority: Vec<String> = vec![leader.clone()];
    for id in &tc.ids {
        if id == &leader {
            continue;
        }
        if minority.len() < 2 {
            minority.push(id.clone());
        } else {
            majority.push(id.clone());
        }
    }
    tc.net.partition(&[minority.clone(), majority.clone()]);

    std::thread::sleep(5 * tc.opts.election_timeout_max); // plenty of failed-election rounds

    let ls = tc.leaders_among(&minority);
    assert!(ls.is_empty(), "minority side elected {:?} — split brain!", ls);
    let ls = tc.leaders_among(&majority);
    assert_eq!(ls.len(), 1, "majority side has {} leaders ({:?}), want exactly 1", ls.len(), ls);

    // Heal: one cluster, one leader, one (max) term again.
    tc.net.heal();
    tc.wait_for_leader(Duration::from_secs(3));
}

// Split votes (even-sized cluster = maximal tie risk) must resolve: term++ plus
// fresh randomized timeouts eventually crowns someone (§5.2's point).
#[test]
fn split_vote_eventually_resolves() {
    let tc = TestCluster::new(4);
    tc.wait_for_leader(Duration::from_secs(5));

    // Force several simultaneous re-elections by repeatedly isolating the leader
    // just long enough for everyone else to time out together.
    for _ in 0..3 {
        let leader = tc.wait_for_leader(Duration::from_secs(5));
        tc.net.disconnect(&leader);
        std::thread::sleep(tc.opts.election_timeout_max);
        tc.net.reconnect(&leader);
    }
    tc.wait_for_leader(Duration::from_secs(5)); // liveness despite the abuse
}

// Election Safety (Figure 3): at most one leader PER TERM, checked while
// deliberately churning leadership.
#[test]
fn at_most_one_leader_per_term() {
    let tc = TestCluster::new(3);
    let mut leaders_by_term: std::collections::BTreeMap<u64, String> = std::collections::BTreeMap::new();

    let check = |leaders_by_term: &mut std::collections::BTreeMap<u64, String>| {
        for id in &tc.ids {
            let rf = &tc.rafts[id];
            let st = rf.inner.lock().unwrap();
            if !st.dead && st.role == LEADER {
                if let Some(prev) = leaders_by_term.get(&st.current_term) {
                    if prev != id {
                        panic!("term {} has two leaders: {} and {}", st.current_term, prev, id);
                    }
                }
                leaders_by_term.insert(st.current_term, id.clone());
            }
        }
    };

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let mut churn = std::time::Instant::now();
    while std::time::Instant::now() < deadline {
        check(&mut leaders_by_term);
        if churn.elapsed() > Duration::from_millis(400) {
            // periodically depose the leader
            let ls = tc.leaders_among(&tc.ids);
            if ls.len() == 1 {
                let id = ls[0].clone();
                tc.net.disconnect(&id);
                let net = std::sync::Arc::clone(&tc.net);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(300));
                    net.reconnect(&id);
                });
            }
            churn = std::time::Instant::now();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
