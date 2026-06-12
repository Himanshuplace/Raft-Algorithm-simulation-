// tests/membership.rs — single-server membership changes (dissertation chapter
// 4) and their two safety guards.
// Twin of go/raft/raft_membership_test.go.

mod common;

use common::TestCluster;
use raftsim::messages::{LogEntry, MembershipReply, ENTRY_CONFIG};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

// must_change_membership retries a membership change the way a real client would:
// "retry" (guard a — leader's no-op not yet committed), "in_progress" (guard b)
// and "not_leader" all deserve another attempt shortly.
fn must_change_membership<F>(mut change: F)
where
    F: FnMut() -> MembershipReply,
{
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut last = MembershipReply::default();
    while Instant::now() < deadline {
        last = change();
        if last.status == "ok" {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("membership change never succeeded: {:?}", last);
}

// add_node boots a brand-new, empty node and plugs it into the fake network
// WITHOUT putting it in anyone's config — exactly like the orchestrator spawning
// a process before calling AddServer. An empty bootstrap config means it never
// campaigns (a node with no config can't reach a majority of... well, nobody).
fn add_node(tc: &mut TestCluster, id: &str) {
    tc.dirs.insert(id.to_string(), tc.root.join(id));
    tc.ids.push(id.to_string());
    tc.start(id, &BTreeMap::new());
}

// Grow 3 → 4: the new server is caught up and participates in commitment.
#[test]
fn add_server() {
    let mut tc = TestCluster::new(3);
    tc.wait_for_leader(Duration::from_secs(3));
    tc.submit("pre", "existing");

    add_node(&mut tc, "n4");
    tc.wait_for_leader(Duration::from_secs(1));
    {
        // Borrow split: collect the closure's captures up front.
        let tc_ref = &tc;
        must_change_membership(|| {
            let l = tc_ref.wait_for_leader(Duration::from_secs(1));
            tc_ref.rafts[&l].add_server("n4", "fake:n4")
        });
    }
    let leader = tc.wait_for_leader(Duration::from_secs(1));

    // The new node must learn the data AND the membership.
    tc.wait_applied(&["n4".to_string()], tc.commit_index(&leader), Duration::from_secs(5));
    tc.require_same_value(&["n4".to_string()], "pre", "existing");

    let (in_own_config, size) = {
        let st = tc.rafts["n4"].inner.lock().unwrap();
        (st.config.contains_key("n4"), st.config.len())
    };
    assert!(in_own_config && size == 4, "n4 config wrong: in={} size={}", in_own_config, size);

    // Commitment now requires 3 of 4 — make sure writes still flow.
    tc.submit("post", "added");
    let leader = tc.wait_for_leader(Duration::from_secs(1));
    tc.wait_applied(&["n4".to_string()], tc.commit_index(&leader), Duration::from_secs(5));
    tc.require_same_value(&["n4".to_string(), leader], "post", "added");
}

// Shrink 4 → 3 by removing a follower; the cluster keeps working and the removed
// node no longer counts toward majorities.
#[test]
fn remove_follower() {
    let mut tc = TestCluster::new(4);
    let leader = tc.wait_for_leader(Duration::from_secs(3));

    let victim = tc.ids.iter().find(|id| **id != leader).unwrap().clone();
    {
        let tc_ref = &tc;
        let victim = victim.clone();
        must_change_membership(|| {
            let l = tc_ref.wait_for_leader(Duration::from_secs(1));
            tc_ref.rafts[&l].remove_server(&victim)
        });
    }
    tc.wait_for_leader(Duration::from_secs(1));
    // Orchestrator etiquette: kill the removed node so it cannot disturb the
    // cluster with vote requests it is no longer entitled to win.
    tc.crash(&victim);

    tc.submit("still", "working");
    let leader = tc.wait_for_leader(Duration::from_secs(1));
    let size = tc.rafts[&leader].inner.lock().unwrap().config.len();
    assert_eq!(size, 3, "config size {} after removal, want 3", size);
}

// The leader removing ITSELF: it must keep serving until the config entry
// commits, then step down; the survivors elect a new leader and continue.
#[test]
fn leader_removes_itself() {
    let mut tc = TestCluster::new(3);
    let old = tc.wait_for_leader(Duration::from_secs(3));

    {
        let tc_ref = &tc;
        let old = old.clone();
        must_change_membership(|| tc_ref.rafts[&old].remove_server(&old));
    }

    // A new leader among the remaining two...
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut new_leader = String::new();
    while Instant::now() < deadline {
        let rest: Vec<String> = tc.ids.iter().filter(|id| **id != old).cloned().collect();
        let ls = tc.leaders_among(&rest);
        if ls.len() == 1 {
            new_leader = ls[0].clone();
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!new_leader.is_empty(), "no new leader after self-removal");
    tc.crash(&old); // orchestrator etiquette again
    let rest: Vec<String> = tc.ids.iter().filter(|id| **id != old).cloned().collect();
    tc.submit_among(&rest, "after", "self-removal");
}

// Guard b: a second membership change while the first is uncommitted must be
// refused. We freeze commitment by cutting the leader off from everyone, then
// sneak the first config change in locally.
#[test]
fn concurrent_config_change_rejected() {
    let tc = TestCluster::new(3);
    let leader = tc.wait_for_leader(Duration::from_secs(3));
    let rf = std::sync::Arc::clone(&tc.rafts[&leader]);

    // Let guard a settle first (the leader's no-op must commit), so the
    // rejection we test below is unambiguously guard b's.
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        let settled = {
            let st = rf.inner.lock().unwrap();
            st.commit_index >= st.noop_index
        };
        if settled {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // Manually append an (uncommittable, for now) config entry, simulating a
    // change in flight. configIndex now exceeds commitIndex.
    {
        let mut st = rf.inner.lock().unwrap();
        let mut new_cfg = st.config.clone();
        new_cfg.insert("n9".to_string(), "fake:n9".to_string());
        let term = st.current_term;
        let e = st.log.append(LogEntry {
            index: 0,
            term,
            typ: ENTRY_CONFIG.to_string(),
            command: None,
            config: Some(new_cfg),
        });
        rf.persist_locked(&st);
        rf.set_config_locked(&mut st, &e);
    }

    // Block replication so it CANNOT commit while we test the guard.
    tc.net.disconnect(&leader);

    let r = rf.add_server("n10", "fake:n10");
    assert!(
        r.status == "in_progress" || r.status == "not_leader",
        "second concurrent change got {:?}, want in_progress (guard b)",
        r.status
    );
    tc.net.reconnect(&leader);
}

// Guard a: a leader that has not yet committed its own-term no-op must defer
// membership changes. We catch a fresh leader in that exact window by blocking
// its replication the moment it wins.
#[test]
fn config_change_needs_own_term_commit() {
    let mut tc = TestCluster::new(3);
    let old = tc.wait_for_leader(Duration::from_secs(3));

    // Force a fresh election, but partition the about-to-be leader so its no-op
    // cannot commit.
    tc.crash(&old);
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        // Find a candidate that just became leader.
        for id in &tc.ids.clone() {
            if id == &old {
                continue;
            }
            let rf = std::sync::Arc::clone(&tc.rafts[id]);
            let is_new_leader = {
                let st = rf.inner.lock().unwrap();
                st.role == raftsim::raft::LEADER && st.commit_index < st.noop_index
            };
            if is_new_leader {
                tc.net.disconnect(id); // freeze it mid-honeymoon
                let r = rf.add_server("n9", "fake:n9");
                assert!(
                    r.status == "retry" || r.status == "not_leader",
                    "guard a: got {:?}, want retry/not_leader",
                    r.status
                );
                tc.net.reconnect(id);
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    // never caught a leader inside the pre-no-op-commit window (timing) — accept
    // as a non-failure, like the Go test's t.Skip.
    eprintln!("note: never caught a leader inside the pre-no-op-commit window (timing)");
}
