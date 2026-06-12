// tests/persistence.rs — crash/restart durability (Figure 2's persistence
// requirements) and log compaction (§7).
// Twin of go/raft/raft_persist_test.go.

mod common;

use common::TestCluster;
use raftsim::messages::RequestVoteArgs;
use std::time::Duration;

// Crash every node after committing data; restart all; the data must still be
// there and a leader must emerge from purely-restored state.
#[test]
fn restart_cluster_keeps_data() {
    let mut tc = TestCluster::new(3);
    tc.wait_for_leader(Duration::from_secs(3));
    tc.submit("persisted", "yes");
    tc.submit("count", "42");

    let ids = tc.ids.clone();
    for id in &ids {
        tc.crash(id);
    }
    let peers = tc.peers_map();
    for id in &ids {
        tc.restart(id, &peers);
    }

    tc.wait_for_leader(Duration::from_secs(5));
    let (v, ok) = tc.get("persisted");
    assert!(ok && v == "yes", "after full restart: get persisted = {:?},{}", v, ok);
    let (v, _) = tc.get("count");
    assert_eq!(v, "42", "after full restart: get count = {:?}", v);
}

// votedFor must survive a crash: a node that voted, crashed, and restarted
// within the SAME term must refuse to vote for a different candidate.
#[test]
fn vote_survives_restart() {
    let mut tc = TestCluster::new(3);
    tc.wait_for_leader(Duration::from_secs(3));

    let id = "n1";
    let term = {
        let st = tc.rafts[id].inner.lock().unwrap();
        st.current_term + 10 // far-future term, nobody else is there yet
    };

    // Vote for X in `term` via the public handler (persists internally).
    let reply = tc.rafts[id].handle_request_vote(&RequestVoteArgs {
        term,
        candidate_id: "nX".to_string(),
        last_log_index: 999,
        last_log_term: 999,
    });
    assert!(reply.vote_granted, "setup vote not granted: {:?}", reply);

    tc.crash(id);
    let peers = tc.peers_map();
    tc.restart(id, &peers);

    // Same term, different candidate, even better log: MUST be denied.
    let reply = tc.rafts[id].handle_request_vote(&RequestVoteArgs {
        term,
        candidate_id: "nY".to_string(),
        last_log_index: 9999,
        last_log_term: 9999,
    });
    assert!(!reply.vote_granted, "restarted node voted twice in one term — split-brain enabler");

    // The original candidate asking again is fine (idempotent re-grant).
    let reply = tc.rafts[id].handle_request_vote(&RequestVoteArgs {
        term,
        candidate_id: "nX".to_string(),
        last_log_index: 999,
        last_log_term: 999,
    });
    assert!(reply.vote_granted, "idempotent re-grant to the same candidate was denied");
}

// Snapshot then restart: the node must reload machine state from the snapshot
// and the (truncated) log without losing anything.
#[test]
fn snapshot_and_restart() {
    let mut tc = TestCluster::new(3);
    tc.wait_for_leader(Duration::from_secs(3));

    for i in 0..8 {
        tc.submit("k", &((b'0' + i) as char).to_string());
    }
    let leader = tc.wait_for_leader(Duration::from_secs(1));
    let ids = tc.ids.clone();
    tc.wait_applied(&ids, tc.commit_index(&leader), Duration::from_secs(3));

    // Force compaction everywhere.
    for id in &ids {
        let idx = tc.rafts[id].force_snapshot();
        assert_ne!(idx, 0, "{} did not snapshot", id);
    }

    // Full crash + restart: state now comes from snapshot + empty-ish log.
    for id in &ids {
        tc.crash(id);
    }
    let peers = tc.peers_map();
    for id in &ids {
        tc.restart(id, &peers);
    }
    tc.wait_for_leader(Duration::from_secs(5));
    let (v, _) = tc.get("k");
    assert_eq!(v, "7", "after snapshot+restart: get k = {:?} want 7", v);
}

// InstallSnapshot end-to-end: a follower that missed everything beyond the
// leader's compaction horizon must be caught up by snapshot, then continue with
// normal AppendEntries.
#[test]
fn install_snapshot_catch_up() {
    let mut tc = TestCluster::new(3);
    let leader = tc.wait_for_leader(Duration::from_secs(3));

    let straggler = tc.ids.iter().find(|id| **id != leader).unwrap().clone();
    tc.net.disconnect(&straggler);

    // Commit a batch, then compact the LEADER's log past it.
    for i in 0..6 {
        tc.submit("s", &((b'a' + i) as char).to_string());
    }
    let leader = tc.wait_for_leader(Duration::from_secs(1));
    let idx = tc.rafts[&leader].force_snapshot();
    assert_ne!(idx, 0, "leader did not snapshot");
    tc.submit("after", "snap"); // some post-snapshot traffic too

    // The straggler returns. The entries it needs are GONE from the leader's
    // log — only InstallSnapshot can repair it.
    tc.net.reconnect(&straggler);
    let leader = tc.wait_for_leader(Duration::from_secs(2));
    tc.wait_applied(&[straggler.clone()], tc.commit_index(&leader), Duration::from_secs(5));

    tc.require_same_value(&[straggler.clone()], "s", "f");
    tc.require_same_value(&[straggler.clone()], "after", "snap");

    // And it really did come via snapshot: the straggler's log floor must have
    // jumped to the leader's compaction point.
    let floor = tc.rafts[&straggler].inner.lock().unwrap().log.last_included_index;
    assert_ne!(floor, 0, "straggler has no snapshot — it was repaired by AppendEntries?!");
}
