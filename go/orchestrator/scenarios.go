// scenarios.go — six scripted, narrated failure stories.
//
// Each scenario prints STEP / EXPECT / OBSERVED lines as it drives a real
// cluster of OS processes through a classic Raft situation, asserting the
// outcome (non-zero exit on failure — the scenarios double as end-to-end
// tests; scripts/test-all.sh runs all of them). docs/scenarios.md tells each
// story in prose; run with --trace-addr + the visualizer to watch them in
// the web UI, source line by source line.
package orchestrator

import (
	"fmt"
	"sort"
	"time"

	"raftsim/raft"
)

// ScenarioNames in menu order.
var ScenarioNames = []string{
	"leader-crash", "split-vote", "stale-leader",
	"log-divergence", "snapshot-catchup", "membership",
}

// ScenarioNodes is the cluster size each scenario is written for. The math
// inside (what counts as a majority, who lands in which partition) depends
// on it, so the orchestrator sizes the cluster from here, not from --nodes.
func ScenarioNodes(name string) int {
	switch name {
	case "split-vote":
		return 4 // even size = maximal split-vote risk
	case "stale-leader":
		return 5 // leader + 1 companion must be a strict minority
	default:
		return 3
	}
}

// RunScenario executes one scenario by name on a freshly spawned cluster.
func RunScenario(c *Cluster, name string) error {
	s := &sctx{c: c}
	switch name {
	case "leader-crash":
		return s.leaderCrash()
	case "split-vote":
		return s.splitVote()
	case "stale-leader":
		return s.staleLeader()
	case "log-divergence":
		return s.logDivergence()
	case "snapshot-catchup":
		return s.snapshotCatchup()
	case "membership":
		return s.membership()
	default:
		return fmt.Errorf("unknown scenario %q (have: %v)", name, ScenarioNames)
	}
}

// sctx carries narration state.
type sctx struct {
	c     *Cluster
	stepN int
}

func (s *sctx) step(format string, a ...any) {
	s.stepN++
	fmt.Printf("\nSTEP %d: %s\n", s.stepN, fmt.Sprintf(format, a...))
}

func (s *sctx) note(format string, a ...any) {
	fmt.Printf("        %s\n", fmt.Sprintf(format, a...))
}

// expect polls cond until it reports success or the deadline passes, then
// prints EXPECT/OBSERVED. The poll-with-deadline style (never bare sleeps)
// keeps scenarios both fast and unflaky.
func (s *sctx) expect(what string, timeout time.Duration, cond func() (bool, string)) error {
	fmt.Printf("EXPECT: %s\n", what)
	deadline := time.Now().Add(timeout)
	var observed string
	for time.Now().Before(deadline) {
		var ok bool
		if ok, observed = cond(); ok {
			fmt.Printf("OBSERVED: %s ✓\n", observed)
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("FAILED waiting for %q — last observed: %s", what, observed)
}

// findLeaderAmong: leader discovery restricted to a subset — vital during
// partitions, when a stranded ex-leader elsewhere still claims the crown.
func (s *sctx) findLeaderAmong(ids []string, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, id := range ids {
			if st, err := s.c.Status(id); err == nil && st.Role == raft.Leader {
				return id, nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return "", fmt.Errorf("no leader among %v within %v", ids, timeout)
}

// submitVia fires one put at one SPECIFIC node, with patience for the answer
// — used to demonstrate what stale leaders do with requests (spoiler: eat
// them until timeout).
func (s *sctx) submitVia(id, key, value string) (*raft.ClientReply, error) {
	s.c.clientSeq++
	cmd := raft.Command{Op: "put", Key: key, Value: value, ClientID: "ctl", Seq: s.c.clientSeq}
	var reply raft.ClientReply
	if err := RPC(s.c.Nodes[id].Addr, raft.MsgClientRequest, &cmd, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

func (s *sctx) others(excluded ...string) []string {
	out := []string{}
	skip := map[string]bool{}
	for _, e := range excluded {
		skip[e] = true
	}
	for _, id := range s.c.IDs() {
		if !skip[id] {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

// ───────────────────────────── 1. leader-crash ─────────────────────────────

// The bread-and-butter failover: kill the leader mid-flight, watch a new one
// rise in a higher term with all committed data intact, then watch the old
// leader come back and meekly rejoin as a follower.
func (s *sctx) leaderCrash() error {
	s.step("waiting for the initial election on a fresh 3-node cluster")
	old, err := s.c.FindLeader(10 * time.Second)
	if err != nil {
		return err
	}
	oldSt, _ := s.c.Status(old)
	s.note("%s leads in term %d", old, oldSt.Term)

	s.step("committing a=1 and b=2 through %s", old)
	for _, kv := range [][2]string{{"a", "1"}, {"b", "2"}} {
		if _, err := s.c.ClientRequest("put", kv[0], kv[1]); err != nil {
			return err
		}
	}

	s.step("KILLING the leader %s (SIGKILL — a power-cord yank)", old)
	s.c.KillNode(old)

	survivors := s.others(old)
	if err := s.expect("a new leader in a higher term among "+fmt.Sprint(survivors), 10*time.Second, func() (bool, string) {
		l, err := s.findLeaderAmong(survivors, time.Second)
		if err != nil {
			return false, "no leader yet"
		}
		st, err := s.c.Status(l)
		if err != nil {
			return false, "status error"
		}
		return st.Term > oldSt.Term, fmt.Sprintf("%s leads in term %d (was %d)", l, st.Term, oldSt.Term)
	}); err != nil {
		return err
	}

	s.step("verifying committed data SURVIVED the crash")
	if err := s.expect("get a == 1 via the new leader", 10*time.Second, func() (bool, string) {
		r, err := s.c.ClientRequest("get", "a", "")
		if err != nil {
			return false, err.Error()
		}
		return r.Found && r.Value == "1", "a = " + r.Value
	}); err != nil {
		return err
	}

	s.step("committing c=3 with the old leader still dead (2 of 3 is a majority)")
	if _, err := s.c.ClientRequest("put", "c", "3"); err != nil {
		return err
	}

	s.step("RESTARTING %s from its on-disk state", old)
	if err := s.c.StartNode(old); err != nil {
		return err
	}
	if err := s.expect(old+" rejoins as a FOLLOWER and catches up on c=3", 10*time.Second, func() (bool, string) {
		st, err := s.c.Status(old)
		if err != nil {
			return false, "not answering yet"
		}
		newLeaderSt, err2 := s.c.Status(st.LeaderHint)
		if err2 != nil {
			return false, "leader status unavailable"
		}
		caughtUp := st.LastApplied >= newLeaderSt.CommitIndex
		return st.Role == raft.Follower && caughtUp,
			fmt.Sprintf("%s role=%s applied=%d (leader commit=%d)", old, st.Role, st.LastApplied, newLeaderSt.CommitIndex)
	}); err != nil {
		return err
	}

	s.note("MORAL: a majority can lose any one member and keep serving; the")
	s.note("returning member is repaired by the leader, not trusted as-is.")
	return nil
}

// ───────────────────────────── 2. split-vote ─────────────────────────────

// Even-sized clusters maximize tie risk: kill the leader of a 4-node cluster
// repeatedly and the remaining 3... can tie 1-1-1? No — but 4 nodes CAN
// split 2-2 when all four race. What randomized timeouts guarantee is not
// "no ties" but "ties die out": each round, term++ and fresh randomness.
// We force several leaderless rounds and verify recovery every time.
func (s *sctx) splitVote() error {
	s.step("fresh 4-node cluster (even size = maximal split-vote risk)")
	if _, err := s.c.FindLeader(10 * time.Second); err != nil {
		return err
	}

	for round := 1; round <= 3; round++ {
		leader, err := s.c.FindLeader(10 * time.Second)
		if err != nil {
			return err
		}
		st, _ := s.c.Status(leader)
		s.step("round %d: killing leader %s (term %d) to force a fresh election", round, leader, st.Term)
		s.c.KillNode(leader)

		survivors := s.others(leader)
		if err := s.expect("survivors elect SOME leader despite possible split votes", 15*time.Second, func() (bool, string) {
			l, err := s.findLeaderAmong(survivors, time.Second)
			if err != nil {
				return false, "still campaigning (split votes burn a term each)"
			}
			lst, _ := s.c.Status(l)
			terms := lst.Term - st.Term
			return true, fmt.Sprintf("%s won term %d (%d term(s) burned getting there)", l, lst.Term, terms-1)
		}); err != nil {
			return err
		}

		s.step("restarting %s before the next round", leader)
		if err := s.c.StartNode(leader); err != nil {
			return err
		}
		time.Sleep(time.Second)
	}

	s.note("MORAL: elections can tie, but each tie burns one term and the next")
	s.note("round re-rolls every node's timeout — ties are unstable, leaders aren't.")
	return nil
}

// ───────────────────────────── 3. stale-leader ─────────────────────────────

// THE safety demo. Partition the leader into a minority: it still believes
// it leads, accepts writes, but can never commit them. The majority elects a
// successor and moves on. On heal, the stale leader is deposed by the higher
// term and its uncommitted writes are erased — proving why "the leader said
// OK" means nothing until a majority has it.
func (s *sctx) staleLeader() error {
	s.step("waiting for a leader on a fresh 5-node cluster")
	stale, err := s.c.FindLeader(10 * time.Second)
	if err != nil {
		return err
	}
	if _, err := s.c.ClientRequest("put", "x", "committed-before"); err != nil {
		return err
	}

	companions := s.others(stale)[:1]
	minority := append([]string{stale}, companions...)
	majority := s.others(minority...)
	s.step("PARTITIONING the leader %s (with %s) away from the majority %v", stale, companions[0], majority)
	if err := s.c.Partition([][]string{minority, majority}); err != nil {
		return err
	}

	s.step("submitting x=doomed THROUGH THE STALE LEADER %s", stale)
	s.note("(it will append the entry locally and wait in vain for acks...)")
	reply, err := s.submitVia(stale, "x", "doomed")
	if err != nil {
		s.note("request errored (%v) — also acceptable: silence is all it gets", err)
	} else if reply.Status == raft.StatusOK {
		return fmt.Errorf("FAILED: stale minority leader COMMITTED a write — safety broken")
	} else {
		s.note("stale leader answered %q after its commit patience ran out ✓", reply.Status)
	}

	s.step("meanwhile, the majority side elects a successor and commits x=2")
	if _, err := s.findLeaderAmong(majority, 15*time.Second); err != nil {
		return err
	}
	s.c.clientSeq++
	maj, _ := s.findLeaderAmong(majority, time.Second)
	if _, err := s.submitVia(maj, "x", "2"); err != nil {
		return err
	}

	s.step("HEALING the partition — the moment of truth for %s", stale)
	if err := s.c.Heal(); err != nil {
		return err
	}

	if err := s.expect(stale+" steps down and adopts the majority's history", 15*time.Second, func() (bool, string) {
		st, err := s.c.Status(stale)
		if err != nil {
			return false, "unreachable"
		}
		majSt, err := s.c.Status(maj)
		if err != nil {
			return false, "majority leader unreachable"
		}
		return st.Role == raft.Follower && st.Term >= majSt.Term && st.LastApplied >= majSt.CommitIndex,
			fmt.Sprintf("%s role=%s term=%d applied=%d", stale, st.Role, st.Term, st.LastApplied)
	}); err != nil {
		return err
	}

	s.step("verifying the doomed write is GONE and the committed one survives")
	if err := s.expect("get x == 2 (not 'doomed')", 10*time.Second, func() (bool, string) {
		r, err := s.c.ClientRequest("get", "x", "")
		if err != nil {
			return false, err.Error()
		}
		return r.Value == "2", "x = " + r.Value
	}); err != nil {
		return err
	}

	s.note("MORAL: 'the leader accepted my write' guarantees nothing. Only a")
	s.note("majority ack does — which is exactly what commitIndex measures.")
	return nil
}

// ─────────────────────────── 4. log-divergence ───────────────────────────

// An isolated leader keeps appending entries no one will ever ack. After it
// is deposed, the new leader's AppendEntries consistency check discovers the
// divergence (conflict hints walk nextIndex back) and overwrites the rogue
// suffix. Watch the node logs: you can see the truncation happen.
func (s *sctx) logDivergence() error {
	s.step("waiting for a leader on a fresh 3-node cluster")
	rogue, err := s.c.FindLeader(10 * time.Second)
	if err != nil {
		return err
	}
	if _, err := s.c.ClientRequest("put", "base", "shared"); err != nil {
		return err
	}

	rest := s.others(rogue)
	s.step("ISOLATING the leader %s from %v", rogue, rest)
	if err := s.c.Partition([][]string{{rogue}, rest}); err != nil {
		return err
	}

	s.step("feeding the isolated leader doomed entries (ghost=1, ghost=2)")
	for i := 1; i <= 2; i++ {
		if r, err := s.submitVia(rogue, "ghost", fmt.Sprint(i)); err == nil && r.Status == raft.StatusOK {
			return fmt.Errorf("FAILED: isolated leader committed — impossible without a majority")
		}
	}
	rogueSt, _ := s.c.Status(rogue)
	s.note("%s log now ends at index %d — entries NOBODY else has", rogue, rogueSt.LogLastIndex)

	s.step("the majority elects a new leader and commits real data")
	if _, err := s.findLeaderAmong(rest, 15*time.Second); err != nil {
		return err
	}
	maj, _ := s.findLeaderAmong(rest, time.Second)
	s.c.clientSeq++
	if _, err := s.submitVia(maj, "good", "yes"); err != nil {
		return err
	}

	s.step("HEALING — the new leader will now repair %s's log", rogue)
	if err := s.c.Heal(); err != nil {
		return err
	}

	if err := s.expect(rogue+"'s divergent suffix is truncated and replaced", 15*time.Second, func() (bool, string) {
		st, err := s.c.Status(rogue)
		if err != nil {
			return false, "unreachable"
		}
		majSt, err := s.c.Status(maj)
		if err != nil {
			return false, "leader unreachable"
		}
		repaired := st.Role == raft.Follower && st.LastApplied >= majSt.CommitIndex
		return repaired, fmt.Sprintf("%s log [%d,%d] applied=%d (leader commit=%d)",
			rogue, st.LogFirstIndex, st.LogLastIndex, st.LastApplied, majSt.CommitIndex)
	}); err != nil {
		return err
	}

	s.step("verifying: 'good' committed, 'ghost' never existed")
	r, err := s.c.ClientRequest("get", "good", "")
	if err != nil || r.Value != "yes" {
		return fmt.Errorf("good=yes lost: %+v %v", r, err)
	}
	r, err = s.c.ClientRequest("get", "ghost", "")
	if err != nil {
		return err
	}
	if r.Found {
		return fmt.Errorf("FAILED: ghost=%s survived — an uncommitted entry leaked into the state machine", r.Value)
	}
	s.note("ghost: (not set) ✓   good: yes ✓")

	s.note("MORAL: a log entry is a PROPOSAL until committed. Divergent proposals")
	s.note("from deposed leaders are garbage-collected by the consistency check.")
	return nil
}

// ────────────────────────── 5. snapshot-catchup ──────────────────────────

// A follower misses so much history that the leader has already compacted
// the entries it needs. AppendEntries cannot help (the entries are GONE) —
// the leader must ship its whole snapshot, then resume normal replication.
func (s *sctx) snapshotCatchup() error {
	s.step("waiting for a leader on a fresh 3-node cluster")
	leader, err := s.c.FindLeader(10 * time.Second)
	if err != nil {
		return err
	}

	straggler := s.others(leader)[0]
	s.step("KILLING follower %s — it will miss everything that follows", straggler)
	s.c.KillNode(straggler)

	s.step("committing 12 entries while %s is down", straggler)
	for i := 1; i <= 12; i++ {
		if _, err := s.c.ClientRequest("put", fmt.Sprintf("key%02d", i), fmt.Sprint(i)); err != nil {
			return err
		}
	}

	s.step("forcing log compaction on the survivors (snapshot + truncate)")
	for _, id := range s.others(straggler) {
		idx, err := s.c.ForceSnapshot(id)
		if err != nil {
			return err
		}
		s.note("%s compacted through index %d — entries below are GONE from its log", id, idx)
	}

	s.step("RESTARTING %s — it needs entries that no longer exist", straggler)
	if err := s.c.StartNode(straggler); err != nil {
		return err
	}

	if err := s.expect(straggler+" is caught up VIA SNAPSHOT (log floor jumped)", 15*time.Second, func() (bool, string) {
		st, err := s.c.Status(straggler)
		if err != nil {
			return false, "not answering yet"
		}
		lst, err := s.c.Status(st.LeaderHint)
		if err != nil {
			return false, "leader unknown"
		}
		ok := st.SnapshotLastIndex > 0 && st.LastApplied >= lst.CommitIndex
		return ok, fmt.Sprintf("%s snapshot@%d applied=%d (leader commit=%d)",
			straggler, st.SnapshotLastIndex, st.LastApplied, lst.CommitIndex)
	}); err != nil {
		return err
	}

	s.step("verifying data integrity after the snapshot install")
	r, err := s.c.ClientRequest("get", "key12", "")
	if err != nil || r.Value != "12" {
		return fmt.Errorf("key12 wrong after catch-up: %+v %v", r, err)
	}
	s.note("key12 = 12 ✓ (restored via snapshot, not log replay)")

	s.note("MORAL: snapshots trade replay history for a state copy; InstallSnapshot")
	s.note("is the leader admitting 'I no longer remember how we got here — here's where we ARE'.")
	return nil
}

// ───────────────────────────── 6. membership ─────────────────────────────

// Grow 3→4 (the newcomer catches up from nothing), then shrink by evicting
// the CURRENT LEADER — the spiciest case: it must replicate its own eviction,
// commit it under the NEW majority, and only then step down.
func (s *sctx) membership() error {
	s.step("fresh 3-node cluster, committing some baseline data")
	if _, err := s.c.FindLeader(10 * time.Second); err != nil {
		return err
	}
	if _, err := s.c.ClientRequest("put", "pre", "existing"); err != nil {
		return err
	}

	s.step("ADD-SERVER n4: spawning an empty node and asking the leader to admit it")
	reply, err := s.c.AddServer("n4")
	if err != nil {
		return err
	}
	if reply.Status != raft.StatusOK {
		return fmt.Errorf("AddServer: %+v", reply)
	}
	s.note("config entry committed — the cluster is now 4 nodes (majority = 3)")

	if err := s.expect("n4 learns the full config AND the data", 15*time.Second, func() (bool, string) {
		st, err := s.c.Status("n4")
		if err != nil {
			return false, "n4 not answering"
		}
		lst, err := s.c.Status(st.LeaderHint)
		if err != nil {
			return false, "leader unknown"
		}
		return len(st.Config) == 4 && st.LastApplied >= lst.CommitIndex,
			fmt.Sprintf("n4 config=%d nodes, applied=%d", len(st.Config), st.LastApplied)
	}); err != nil {
		return err
	}

	leader, err := s.c.FindLeader(5 * time.Second)
	if err != nil {
		return err
	}
	s.step("REMOVE-SERVER %s — evicting the CURRENT LEADER itself", leader)
	s.note("(it must commit its own eviction under the new majority, then step down)")
	reply, err = s.c.RemoveServer(leader)
	if err != nil {
		return err
	}
	if reply.Status != raft.StatusOK {
		return fmt.Errorf("RemoveServer: %+v", reply)
	}

	rest := s.others(leader)
	if err := s.expect("a new leader among "+fmt.Sprint(rest)+" with a 3-node config", 15*time.Second, func() (bool, string) {
		l, err := s.findLeaderAmong(rest, time.Second)
		if err != nil {
			return false, "no leader yet"
		}
		st, _ := s.c.Status(l)
		return len(st.Config) == 3, fmt.Sprintf("%s leads, config=%d nodes", l, len(st.Config))
	}); err != nil {
		return err
	}

	s.step("verifying the cluster still serves reads and writes")
	if _, err := s.c.ClientRequest("put", "post", "rebalanced"); err != nil {
		return err
	}
	r, err := s.c.ClientRequest("get", "pre", "")
	if err != nil || r.Value != "existing" {
		return fmt.Errorf("pre-existing data lost: %+v %v", r, err)
	}
	s.note("pre = existing ✓   post = rebalanced ✓")

	s.note("MORAL: membership is just another log entry — agreed upon by the very")
	s.note("machinery it reconfigures, one server at a time so majorities always overlap.")
	return nil
}
