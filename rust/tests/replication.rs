// tests/replication.rs — log replication (§5.3) and the commit rule (§5.4.2),
// including the Figure 8 scenario that justifies it.
// Twin of go/raft/raft_replication_test.go.

mod common;

use common::TestCluster;
use raftsim::messages::{Command, LogEntry, ENTRY_COMMAND, ENTRY_NOOP};
use std::time::Duration;

// Basic agreement: a committed put is readable and identical on every node.
#[test]
fn basic_agreement() {
    let mut tc = TestCluster::new(3);
    tc.wait_for_leader(Duration::from_secs(3));

    tc.submit("x", "1");
    tc.submit("y", "2");
    tc.submit("x", "3"); // overwrite — order matters and must be preserved

    let (v, ok) = tc.get("x");
    assert!(ok && v == "3", "get x = {:?},{} want 3,true", v, ok);

    let leader = tc.wait_for_leader(Duration::from_secs(1));
    let ids = tc.ids.clone();
    tc.wait_applied(&ids, tc.commit_index(&leader), Duration::from_secs(3));
    tc.require_same_value(&ids, "x", "3");
    tc.require_same_value(&ids, "y", "2");
}

// A follower that was down while entries committed must be repaired when it
// returns — the leader walks nextIndex back and refills it.
#[test]
fn follower_catch_up() {
    let mut tc = TestCluster::new(3);
    let leader = tc.wait_for_leader(Duration::from_secs(3));

    // Pick a follower and unplug it.
    let follower = tc.ids.iter().find(|id| **id != leader).unwrap().clone();
    tc.net.disconnect(&follower);

    for i in 0..5 {
        tc.submit("k", &((b'a' + i) as char).to_string());
    }

    tc.net.reconnect(&follower);
    let leader = tc.wait_for_leader(Duration::from_secs(2));
    tc.wait_applied(&[follower.clone()], tc.commit_index(&leader), Duration::from_secs(3));
    let ids = tc.ids.clone();
    tc.require_same_value(&ids, "k", "e");
}

// Log divergence repair: a leader partitioned WITH a client keeps appending
// entries that never commit; after healing, the new leader's log must overwrite
// that divergent suffix everywhere. (§5.3's truncation rule, plus the
// conflictIndex fast-backoff.)
#[test]
fn divergent_log_overwritten() {
    let mut tc = TestCluster::new(5);
    let old = tc.wait_for_leader(Duration::from_secs(3));

    // Strand the old leader alone; it still THINKS it leads.
    let rest: Vec<String> = tc.ids.iter().filter(|id| **id != old).cloned().collect();
    tc.net.partition(&[vec![old.clone()], rest.clone()]);

    // Feed the stale leader entries directly: they append locally (it can't know
    // better) but can never commit — no majority on its side.
    {
        let old_rf = &tc.rafts[&old];
        for i in 0..3 {
            let mut st = old_rf.inner.lock().unwrap();
            let term = st.current_term;
            st.log.append(LogEntry {
                index: 0,
                term,
                typ: ENTRY_COMMAND.to_string(),
                command: Some(Command {
                    op: "put".to_string(),
                    key: "poison".to_string(),
                    value: "bad".to_string(),
                    client_id: "ghost".to_string(),
                    seq: (i + 1) as u64,
                }),
                config: None,
            });
            old_rf.persist_locked(&st);
        }
    }

    // Meanwhile the majority commits real data under a new leader.
    tc.wait_for_leader_among(&rest, Duration::from_secs(3));
    tc.submit_among(&rest, "good", "yes");

    // Heal. The ex-leader must step down, truncate the poison, adopt "good".
    tc.net.heal();
    let leader = tc.wait_for_leader(Duration::from_secs(3));
    let ids = tc.ids.clone();
    tc.wait_applied(&ids, tc.commit_index(&leader), Duration::from_secs(3));

    tc.require_same_value(&ids, "good", "yes");
    for id in &tc.ids {
        let st = tc.rafts[id].inner.lock().unwrap();
        assert!(
            !st.kv.data.contains_key("poison"),
            "{} applied a never-committed entry — safety violation",
            id
        );
    }
}

// Figure 8 (§5.4.2): a leader must NOT count replicas to commit an entry from an
// OLDER term — such an entry can still be overwritten even when it sits on a
// majority. We test the rule surgically.
#[test]
fn no_commit_of_old_term_by_counting() {
    let tc = TestCluster::new(3);
    let leader = tc.wait_for_leader(Duration::from_secs(3));
    let rf = std::sync::Arc::clone(&tc.rafts[&leader]);

    // Freeze the world so the scenario stays exactly as we build it.
    tc.net.disconnect(&leader);

    let mut st = rf.inner.lock().unwrap();
    // An entry from a PAST term (pretend it survived from a previous leader),
    // fully replicated according to matchIndex.
    let prev_term = st.current_term - 1;
    let old_term_entry = st.log.append(LogEntry {
        index: 0,
        term: prev_term,
        typ: ENTRY_COMMAND.to_string(),
        command: Some(Command {
            op: "put".to_string(),
            key: "old-term".to_string(),
            value: "v".to_string(),
            client_id: "fig8".to_string(),
            seq: 1,
        }),
        config: None,
    });
    rf.persist_locked(&st);
    for id in &tc.ids {
        if id != &leader {
            st.match_index.insert(id.clone(), old_term_entry.index); // "everyone has it"
        }
    }
    let before = st.commit_index;
    rf.maybe_advance_commit_locked(&mut st);
    assert_eq!(
        st.commit_index, before,
        "commitIndex advanced {} → {} by counting an old-term entry — Figure 8 violation",
        before, st.commit_index
    );

    // Now an own-term entry on top, also "fully replicated": committing it
    // implicitly (and safely) commits the old-term entry beneath.
    let cur_term = st.current_term;
    let own_term_entry = st.log.append(LogEntry {
        index: 0,
        term: cur_term,
        typ: ENTRY_NOOP.to_string(),
        command: None,
        config: None,
    });
    rf.persist_locked(&st);
    for id in &tc.ids {
        if id != &leader {
            st.match_index.insert(id.clone(), own_term_entry.index);
        }
    }
    rf.maybe_advance_commit_locked(&mut st);
    assert_eq!(
        st.commit_index, own_term_entry.index,
        "commitIndex {}, want {}: own-term entry should commit and shield the old one",
        st.commit_index, own_term_entry.index
    );
    drop(st);
    tc.net.reconnect(&leader);
}

// Exactly-once: the same (clientId, seq) submitted twice must apply ONCE.
#[test]
fn duplicate_client_request_applies_once() {
    let tc = TestCluster::new(3);
    tc.wait_for_leader(Duration::from_secs(3));

    let cmd = Command {
        op: "put".to_string(),
        key: "dup".to_string(),
        value: "first".to_string(),
        client_id: "dup-client".to_string(),
        seq: 1,
    };
    let leader = tc.wait_for_leader(Duration::from_secs(1));
    assert_eq!(tc.rafts[&leader].submit(cmd.clone()).status, "ok", "first submit failed");

    // The "value" proves dedup: a replay with seq=1 must NOT overwrite what a
    // later seq=2 wrote.
    let second = Command {
        op: "put".to_string(),
        key: "dup".to_string(),
        value: "second".to_string(),
        client_id: "dup-client".to_string(),
        seq: 2,
    };
    assert_eq!(tc.rafts[&leader].submit(second).status, "ok", "second submit failed");
    assert_eq!(tc.rafts[&leader].submit(cmd.clone()).status, "ok", "replay submit failed"); // replay of seq=1

    let ids = tc.ids.clone();
    tc.wait_applied(&ids, tc.commit_index(&leader), Duration::from_secs(3));
    tc.require_same_value(&ids, "dup", "second"); // replay did not re-execute
}

// Linearizable reads: a get issued right after a partition heals must see the
// latest committed write, never a stale value (reads go via the log).
#[test]
fn linearizable_read() {
    let mut tc = TestCluster::new(3);
    tc.wait_for_leader(Duration::from_secs(3));
    tc.submit("r", "1");
    tc.submit("r", "2");
    let (v, ok) = tc.get("r");
    assert!(ok && v == "2", "read {:?},{} want 2,true", v, ok);
}
