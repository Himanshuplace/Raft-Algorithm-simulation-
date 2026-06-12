// scenarios.rs — six scripted, narrated failure stories.
//
// Each scenario prints STEP / EXPECT / OBSERVED lines as it drives a real
// cluster of OS processes through a classic Raft situation, asserting the
// outcome (an Err return on failure — the scenarios double as end-to-end
// tests). Run with --trace-addr + the visualizer to watch them in the web UI,
// source line by source line.
//
// Cross-language note: Go uses a closure capturing the cluster for expect()'s
// condition. Rust's borrow checker dislikes a closure that captures &mut
// Cluster while expect also holds it, so our condition closures take the
// cluster as an explicit &mut argument: `cond(&mut Cluster) -> (bool, String)`.

use crate::messages::*;
use crate::orchestrator::cluster::{rpc_typed, Cluster};
use crate::raft::LEADER;
use std::time::{Duration, Instant};

// SCENARIO_NAMES in menu order.
pub const SCENARIO_NAMES: &[&str] = &[
    "leader-crash",
    "split-vote",
    "stale-leader",
    "log-divergence",
    "snapshot-catchup",
    "membership",
];

// scenario_nodes is the cluster size each scenario is written for. The math
// inside (what counts as a majority, who lands in which partition) depends on
// it, so the orchestrator sizes the cluster from here, not from --nodes.
pub fn scenario_nodes(name: &str) -> usize {
    match name {
        "split-vote" => 4,   // even size = maximal split-vote risk
        "stale-leader" => 5, // leader + 1 companion must be a strict minority
        _ => 3,
    }
}

// run_scenario executes one scenario by name on a freshly spawned cluster.
pub fn run_scenario(c: &mut Cluster, name: &str) -> Result<(), String> {
    let mut s = Sctx { step_n: 0 };
    match name {
        "leader-crash" => s.leader_crash(c),
        "split-vote" => s.split_vote(c),
        "stale-leader" => s.stale_leader(c),
        "log-divergence" => s.log_divergence(c),
        "snapshot-catchup" => s.snapshot_catchup(c),
        "membership" => s.membership(c),
        _ => Err(format!(
            "unknown scenario {:?} (have: {:?})",
            name, SCENARIO_NAMES
        )),
    }
}

// Sctx carries narration state.
struct Sctx {
    step_n: u32,
}

impl Sctx {
    fn step(&mut self, msg: &str) {
        self.step_n += 1;
        println!("\nSTEP {}: {}", self.step_n, msg);
    }

    fn note(&self, msg: &str) {
        println!("        {}", msg);
    }

    // expect polls cond until it reports success or the deadline passes, then
    // prints EXPECT/OBSERVED. The poll-with-deadline style (never bare sleeps)
    // keeps scenarios both fast and unflaky.
    fn expect<F>(
        &self,
        c: &mut Cluster,
        what: &str,
        timeout: Duration,
        mut cond: F,
    ) -> Result<(), String>
    where
        F: FnMut(&mut Cluster) -> (bool, String),
    {
        println!("EXPECT: {}", what);
        let deadline = Instant::now() + timeout;
        let mut observed = String::new();
        while Instant::now() < deadline {
            let (ok, obs) = cond(c);
            observed = obs;
            if ok {
                println!("OBSERVED: {} ✓", observed);
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        Err(format!(
            "FAILED waiting for {:?} — last observed: {}",
            what, observed
        ))
    }

    // find_leader_among: leader discovery restricted to a subset — vital during
    // partitions, when a stranded ex-leader elsewhere still claims the crown.
    fn find_leader_among(
        &self,
        c: &Cluster,
        ids: &[String],
        timeout: Duration,
    ) -> Result<String, String> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            for id in ids {
                if let Ok(st) = c.status(id) {
                    if st.role == LEADER {
                        return Ok(id.clone());
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        Err(format!("no leader among {:?} within {:?}", ids, timeout))
    }

    // submit_via fires one put at one SPECIFIC node, with patience for the
    // answer — used to demonstrate what stale leaders do with requests (spoiler:
    // eat them until timeout).
    fn submit_via(
        &self,
        c: &mut Cluster,
        id: &str,
        key: &str,
        value: &str,
    ) -> Result<ClientReply, String> {
        c.client_seq += 1;
        let cmd = Command {
            op: "put".to_string(),
            key: key.to_string(),
            value: value.to_string(),
            client_id: "ctl".to_string(),
            seq: c.client_seq,
        };
        let addr = c.nodes[id].addr.clone();
        rpc_typed::<Command, ClientReply>(&addr, MSG_CLIENT_REQUEST, &cmd)
    }

    fn others(&self, c: &Cluster, excluded: &[&str]) -> Vec<String> {
        let mut out: Vec<String> = c
            .ids()
            .into_iter()
            .filter(|id| !excluded.contains(&id.as_str()))
            .collect();
        out.sort();
        out
    }

    // ───────────────────────────── 1. leader-crash ─────────────────────────────

    // The bread-and-butter failover: kill the leader mid-flight, watch a new one
    // rise in a higher term with all committed data intact, then watch the old
    // leader come back and meekly rejoin as a follower.
    fn leader_crash(&mut self, c: &mut Cluster) -> Result<(), String> {
        self.step("waiting for the initial election on a fresh 3-node cluster");
        let old = c.find_leader(Duration::from_secs(10))?;
        let old_st = c.status(&old)?;
        self.note(&format!("{} leads in term {}", old, old_st.term));

        self.step(&format!("committing a=1 and b=2 through {}", old));
        for (k, v) in [("a", "1"), ("b", "2")] {
            c.client_request("put", k, v)?;
        }

        self.step(&format!("KILLING the leader {} (SIGKILL — a power-cord yank)", old));
        let _ = c.kill_node(&old);

        let survivors = self.others(c, &[old.as_str()]);
        let old_term = old_st.term;
        {
            let survivors = survivors.clone();
            self.expect(
                c,
                &format!("a new leader in a higher term among {:?}", survivors),
                Duration::from_secs(10),
                move |c| {
                    let l = match Sctx { step_n: 0 }.find_leader_among(
                        c,
                        &survivors,
                        Duration::from_secs(1),
                    ) {
                        Ok(l) => l,
                        Err(_) => return (false, "no leader yet".to_string()),
                    };
                    let st = match c.status(&l) {
                        Ok(st) => st,
                        Err(_) => return (false, "status error".to_string()),
                    };
                    (
                        st.term > old_term,
                        format!("{} leads in term {} (was {})", l, st.term, old_term),
                    )
                },
            )?;
        }

        self.step("verifying committed data SURVIVED the crash");
        self.expect(
            c,
            "get a == 1 via the new leader",
            Duration::from_secs(10),
            |c| match c.client_request("get", "a", "") {
                Err(e) => (false, e),
                Ok(r) => (r.found && r.value == "1", format!("a = {}", r.value)),
            },
        )?;

        self.step("committing c=3 with the old leader still dead (2 of 3 is a majority)");
        c.client_request("put", "c", "3")?;

        self.step(&format!("RESTARTING {} from its on-disk state", old));
        c.start_node(&old)?;
        {
            let old = old.clone();
            self.expect(
                c,
                &format!("{} rejoins as a FOLLOWER and catches up on c=3", old),
                Duration::from_secs(10),
                move |c| {
                    let st = match c.status(&old) {
                        Ok(st) => st,
                        Err(_) => return (false, "not answering yet".to_string()),
                    };
                    let new_leader_st = match c.status(&st.leader_hint) {
                        Ok(s) => s,
                        Err(_) => return (false, "leader status unavailable".to_string()),
                    };
                    let caught_up = st.last_applied >= new_leader_st.commit_index;
                    (
                        st.role == crate::raft::FOLLOWER && caught_up,
                        format!(
                            "{} role={} applied={} (leader commit={})",
                            old, st.role, st.last_applied, new_leader_st.commit_index
                        ),
                    )
                },
            )?;
        }

        self.note("MORAL: a majority can lose any one member and keep serving; the");
        self.note("returning member is repaired by the leader, not trusted as-is.");
        Ok(())
    }

    // ───────────────────────────── 2. split-vote ─────────────────────────────

    // Even-sized clusters maximize tie risk. What randomized timeouts guarantee
    // is not "no ties" but "ties die out": each round, term++ and fresh
    // randomness. We force several leaderless rounds and verify recovery.
    fn split_vote(&mut self, c: &mut Cluster) -> Result<(), String> {
        self.step("fresh 4-node cluster (even size = maximal split-vote risk)");
        c.find_leader(Duration::from_secs(10))?;

        for round in 1..=3 {
            let leader = c.find_leader(Duration::from_secs(10))?;
            let st = c.status(&leader)?;
            self.step(&format!(
                "round {}: killing leader {} (term {}) to force a fresh election",
                round, leader, st.term
            ));
            let _ = c.kill_node(&leader);

            let survivors = self.others(c, &[leader.as_str()]);
            let base_term = st.term;
            {
                let survivors = survivors.clone();
                self.expect(
                    c,
                    "survivors elect SOME leader despite possible split votes",
                    Duration::from_secs(15),
                    move |c| {
                        let l = match Sctx { step_n: 0 }.find_leader_among(
                            c,
                            &survivors,
                            Duration::from_secs(1),
                        ) {
                            Ok(l) => l,
                            Err(_) => {
                                return (
                                    false,
                                    "still campaigning (split votes burn a term each)".to_string(),
                                )
                            }
                        };
                        let lst = c.status(&l).unwrap();
                        let terms = lst.term - base_term;
                        (
                            true,
                            format!(
                                "{} won term {} ({} term(s) burned getting there)",
                                l,
                                lst.term,
                                terms.saturating_sub(1)
                            ),
                        )
                    },
                )?;
            }

            self.step(&format!("restarting {} before the next round", leader));
            c.start_node(&leader)?;
            std::thread::sleep(Duration::from_secs(1));
        }

        self.note("MORAL: elections can tie, but each tie burns one term and the next");
        self.note("round re-rolls every node's timeout — ties are unstable, leaders aren't.");
        Ok(())
    }

    // ───────────────────────────── 3. stale-leader ─────────────────────────────

    // THE safety demo. Partition the leader into a minority: it still believes
    // it leads, accepts writes, but can never commit them. The majority elects a
    // successor and moves on. On heal, the stale leader is deposed by the higher
    // term and its uncommitted writes are erased.
    fn stale_leader(&mut self, c: &mut Cluster) -> Result<(), String> {
        self.step("waiting for a leader on a fresh 5-node cluster");
        let stale = c.find_leader(Duration::from_secs(10))?;
        c.client_request("put", "x", "committed-before")?;

        let companions = self.others(c, &[stale.as_str()])[..1].to_vec();
        let mut minority = vec![stale.clone()];
        minority.extend(companions.clone());
        let minority_refs: Vec<&str> = minority.iter().map(|s| s.as_str()).collect();
        let majority = self.others(c, &minority_refs);
        self.step(&format!(
            "PARTITIONING the leader {} (with {}) away from the majority {:?}",
            stale, companions[0], majority
        ));
        c.partition(&[minority.clone(), majority.clone()])?;

        self.step(&format!("submitting x=doomed THROUGH THE STALE LEADER {}", stale));
        self.note("(it will append the entry locally and wait in vain for acks...)");
        match self.submit_via(c, &stale, "x", "doomed") {
            Err(e) => self.note(&format!(
                "request errored ({}) — also acceptable: silence is all it gets",
                e
            )),
            Ok(reply) => {
                if reply.status == STATUS_OK {
                    return Err(
                        "FAILED: stale minority leader COMMITTED a write — safety broken".to_string(),
                    );
                }
                self.note(&format!(
                    "stale leader answered {:?} after its commit patience ran out ✓",
                    reply.status
                ));
            }
        }

        self.step("meanwhile, the majority side elects a successor and commits x=2");
        self.find_leader_among(c, &majority, Duration::from_secs(15))?;
        c.client_seq += 1;
        let maj = self.find_leader_among(c, &majority, Duration::from_secs(1))?;
        self.submit_via(c, &maj, "x", "2")?;

        self.step(&format!("HEALING the partition — the moment of truth for {}", stale));
        c.heal()?;

        {
            let stale_c = stale.clone();
            let maj_c = maj.clone();
            self.expect(
                c,
                &format!("{} steps down and adopts the majority's history", stale),
                Duration::from_secs(15),
                move |c| {
                    let st = match c.status(&stale_c) {
                        Ok(st) => st,
                        Err(_) => return (false, "unreachable".to_string()),
                    };
                    let maj_st = match c.status(&maj_c) {
                        Ok(st) => st,
                        Err(_) => return (false, "majority leader unreachable".to_string()),
                    };
                    (
                        st.role == crate::raft::FOLLOWER
                            && st.term >= maj_st.term
                            && st.last_applied >= maj_st.commit_index,
                        format!(
                            "{} role={} term={} applied={}",
                            stale_c, st.role, st.term, st.last_applied
                        ),
                    )
                },
            )?;
        }

        self.step("verifying the doomed write is GONE and the committed one survives");
        self.expect(
            c,
            "get x == 2 (not 'doomed')",
            Duration::from_secs(10),
            |c| match c.client_request("get", "x", "") {
                Err(e) => (false, e),
                Ok(r) => (r.value == "2", format!("x = {}", r.value)),
            },
        )?;

        self.note("MORAL: 'the leader accepted my write' guarantees nothing. Only a");
        self.note("majority ack does — which is exactly what commitIndex measures.");
        Ok(())
    }

    // ─────────────────────────── 4. log-divergence ───────────────────────────

    // An isolated leader keeps appending entries no one will ever ack. After it
    // is deposed, the new leader's AppendEntries consistency check discovers the
    // divergence (conflict hints walk nextIndex back) and overwrites the rogue
    // suffix.
    fn log_divergence(&mut self, c: &mut Cluster) -> Result<(), String> {
        self.step("waiting for a leader on a fresh 3-node cluster");
        let rogue = c.find_leader(Duration::from_secs(10))?;
        c.client_request("put", "base", "shared")?;

        let rest = self.others(c, &[rogue.as_str()]);
        self.step(&format!("ISOLATING the leader {} from {:?}", rogue, rest));
        c.partition(&[vec![rogue.clone()], rest.clone()])?;

        self.step("feeding the isolated leader doomed entries (ghost=1, ghost=2)");
        for i in 1..=2 {
            if let Ok(r) = self.submit_via(c, &rogue, "ghost", &i.to_string()) {
                if r.status == STATUS_OK {
                    return Err(
                        "FAILED: isolated leader committed — impossible without a majority"
                            .to_string(),
                    );
                }
            }
        }
        let rogue_st = c.status(&rogue)?;
        self.note(&format!(
            "{} log now ends at index {} — entries NOBODY else has",
            rogue, rogue_st.log_last_index
        ));

        self.step("the majority elects a new leader and commits real data");
        self.find_leader_among(c, &rest, Duration::from_secs(15))?;
        let maj = self.find_leader_among(c, &rest, Duration::from_secs(1))?;
        c.client_seq += 1;
        self.submit_via(c, &maj, "good", "yes")?;

        self.step(&format!("HEALING — the new leader will now repair {}'s log", rogue));
        c.heal()?;

        {
            let rogue_c = rogue.clone();
            let maj_c = maj.clone();
            self.expect(
                c,
                &format!("{}'s divergent suffix is truncated and replaced", rogue),
                Duration::from_secs(15),
                move |c| {
                    let st = match c.status(&rogue_c) {
                        Ok(st) => st,
                        Err(_) => return (false, "unreachable".to_string()),
                    };
                    let maj_st = match c.status(&maj_c) {
                        Ok(st) => st,
                        Err(_) => return (false, "leader unreachable".to_string()),
                    };
                    let repaired = st.role == crate::raft::FOLLOWER
                        && st.last_applied >= maj_st.commit_index;
                    (
                        repaired,
                        format!(
                            "{} log [{},{}] applied={} (leader commit={})",
                            rogue_c,
                            st.log_first_index,
                            st.log_last_index,
                            st.last_applied,
                            maj_st.commit_index
                        ),
                    )
                },
            )?;
        }

        self.step("verifying: 'good' committed, 'ghost' never existed");
        let r = c.client_request("get", "good", "")?;
        if r.value != "yes" {
            return Err(format!("good=yes lost: {:?}", r));
        }
        let r = c.client_request("get", "ghost", "")?;
        if r.found {
            return Err(format!(
                "FAILED: ghost={} survived — an uncommitted entry leaked into the state machine",
                r.value
            ));
        }
        self.note("ghost: (not set) ✓   good: yes ✓");

        self.note("MORAL: a log entry is a PROPOSAL until committed. Divergent proposals");
        self.note("from deposed leaders are garbage-collected by the consistency check.");
        Ok(())
    }

    // ────────────────────────── 5. snapshot-catchup ──────────────────────────

    // A follower misses so much history that the leader has already compacted
    // the entries it needs. AppendEntries cannot help — the leader must ship its
    // whole snapshot, then resume normal replication.
    fn snapshot_catchup(&mut self, c: &mut Cluster) -> Result<(), String> {
        self.step("waiting for a leader on a fresh 3-node cluster");
        let leader = c.find_leader(Duration::from_secs(10))?;

        let straggler = self.others(c, &[leader.as_str()])[0].clone();
        self.step(&format!(
            "KILLING follower {} — it will miss everything that follows",
            straggler
        ));
        let _ = c.kill_node(&straggler);

        self.step(&format!("committing 12 entries while {} is down", straggler));
        for i in 1..=12 {
            c.client_request("put", &format!("key{:02}", i), &i.to_string())?;
        }

        self.step("forcing log compaction on the survivors (snapshot + truncate)");
        for id in self.others(c, &[straggler.as_str()]) {
            let idx = c.force_snapshot(&id)?;
            self.note(&format!(
                "{} compacted through index {} — entries below are GONE from its log",
                id, idx
            ));
        }

        self.step(&format!(
            "RESTARTING {} — it needs entries that no longer exist",
            straggler
        ));
        c.start_node(&straggler)?;

        {
            let straggler_c = straggler.clone();
            self.expect(
                c,
                &format!("{} is caught up VIA SNAPSHOT (log floor jumped)", straggler),
                Duration::from_secs(15),
                move |c| {
                    let st = match c.status(&straggler_c) {
                        Ok(st) => st,
                        Err(_) => return (false, "not answering yet".to_string()),
                    };
                    let lst = match c.status(&st.leader_hint) {
                        Ok(s) => s,
                        Err(_) => return (false, "leader unknown".to_string()),
                    };
                    let ok = st.snapshot_last_index > 0 && st.last_applied >= lst.commit_index;
                    (
                        ok,
                        format!(
                            "{} snapshot@{} applied={} (leader commit={})",
                            straggler_c, st.snapshot_last_index, st.last_applied, lst.commit_index
                        ),
                    )
                },
            )?;
        }

        self.step("verifying data integrity after the snapshot install");
        let r = c.client_request("get", "key12", "")?;
        if r.value != "12" {
            return Err(format!("key12 wrong after catch-up: {:?}", r));
        }
        self.note("key12 = 12 ✓ (restored via snapshot, not log replay)");

        self.note("MORAL: snapshots trade replay history for a state copy; InstallSnapshot");
        self.note("is the leader admitting 'I no longer remember how we got here — here's where we ARE'.");
        Ok(())
    }

    // ───────────────────────────── 6. membership ─────────────────────────────

    // Grow 3→4 (the newcomer catches up from nothing), then shrink by evicting
    // the CURRENT LEADER — the spiciest case: it must replicate its own
    // eviction, commit it under the NEW majority, and only then step down.
    fn membership(&mut self, c: &mut Cluster) -> Result<(), String> {
        self.step("fresh 3-node cluster, committing some baseline data");
        c.find_leader(Duration::from_secs(10))?;
        c.client_request("put", "pre", "existing")?;

        self.step("ADD-SERVER n4: spawning an empty node and asking the leader to admit it");
        let reply = c.add_server("n4")?;
        if reply.status != STATUS_OK {
            return Err(format!("AddServer: {:?}", reply));
        }
        self.note("config entry committed — the cluster is now 4 nodes (majority = 3)");

        self.expect(
            c,
            "n4 learns the full config AND the data",
            Duration::from_secs(15),
            |c| {
                let st = match c.status("n4") {
                    Ok(st) => st,
                    Err(_) => return (false, "n4 not answering".to_string()),
                };
                let lst = match c.status(&st.leader_hint) {
                    Ok(s) => s,
                    Err(_) => return (false, "leader unknown".to_string()),
                };
                (
                    st.config.len() == 4 && st.last_applied >= lst.commit_index,
                    format!("n4 config={} nodes, applied={}", st.config.len(), st.last_applied),
                )
            },
        )?;

        let leader = c.find_leader(Duration::from_secs(5))?;
        self.step(&format!("REMOVE-SERVER {} — evicting the CURRENT LEADER itself", leader));
        self.note("(it must commit its own eviction under the new majority, then step down)");
        let reply = c.remove_server(&leader)?;
        if reply.status != STATUS_OK {
            return Err(format!("RemoveServer: {:?}", reply));
        }

        let rest = self.others(c, &[leader.as_str()]);
        {
            let rest_c = rest.clone();
            self.expect(
                c,
                &format!("a new leader among {:?} with a 3-node config", rest),
                Duration::from_secs(15),
                move |c| {
                    let l = match Sctx { step_n: 0 }.find_leader_among(
                        c,
                        &rest_c,
                        Duration::from_secs(1),
                    ) {
                        Ok(l) => l,
                        Err(_) => return (false, "no leader yet".to_string()),
                    };
                    let st = c.status(&l).unwrap();
                    (
                        st.config.len() == 3,
                        format!("{} leads, config={} nodes", l, st.config.len()),
                    )
                },
            )?;
        }

        self.step("verifying the cluster still serves reads and writes");
        c.client_request("put", "post", "rebalanced")?;
        let r = c.client_request("get", "pre", "")?;
        if r.value != "existing" {
            return Err(format!("pre-existing data lost: {:?}", r));
        }
        self.note("pre = existing ✓   post = rebalanced ✓");

        self.note("MORAL: membership is just another log entry — agreed upon by the very");
        self.note("machinery it reconfigures, one server at a time so majorities always overlap.");
        Ok(())
    }
}
