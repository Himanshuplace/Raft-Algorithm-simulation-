# The Six Scenarios — what each one proves, and what to watch for

Both orchestrators ship the same six scripted stories:

```console
$ go/bin/raftctl scenario <name>          # Go cluster
$ rust/target/release/ctl scenario <name> # Rust cluster
$ ... scenario all                        # the whole tour
```

Each prints `STEP / EXPECT / OBSERVED` lines as it drives **real OS
processes** through a classic Raft situation and asserts the outcome (a
failed assertion exits non-zero, which is why `scripts/test-all.sh` uses the
scenarios as the end-to-end test suite).

The best way to consume them: run with the visualizer attached —

```console
$ ./visualise/server/raftviz &                  # http://127.0.0.1:8080
$ go/bin/raftctl scenario stale-leader --trace-addr 127.0.0.1:22000
```

— then scrub backwards through the timeline and watch each step happen at
the source-line level.

---

## 1. `leader-crash` — the bread-and-butter failover

**Story:** elect a leader, commit `a=1, b=2`, SIGKILL the leader,
watch the survivors elect a successor in a higher term, verify the data
survived, commit more with the node still dead, then restart it and watch it
rejoin as a *follower* and get repaired.

**What it proves:** committed = durable on a majority. Any single node —
including the leader — is expendable at any instant.

**Watch in the trace:** `election_timeout` on a survivor → `become_candidate`
→ two `vote_granted` → `become_leader` (note the term bump) → the restarted
old leader's `node_start` followed by `append_ok`s as it catches up.

## 2. `split-vote` — why timeouts are randomized

**Story:** on a 4-node cluster (even = maximal tie risk), kill the leader
three times. Some rounds, two survivors time out together, split the vote
2–2, and *nobody* wins that term.

**What it proves:** ties are possible but unstable. Every failed round burns
one term number and re-rolls every node's random timeout (§5.2); the
probability of repeated ties decays geometrically.

**Watch in the trace:** occasionally two `become_candidate` events with the
same term, a `vote_denied` ("already voted"), then a quiet beat — and the
next term's election succeeding.

## 3. `stale-leader` — THE safety demonstration

**Story:** partition the leader (plus one companion) away from a 5-node
cluster's majority. Submit `x=doomed` through the stale leader: it appends
the entry and waits for acks that never come — the client gets a timeout, not
an OK. The majority side elects a successor and commits `x=2`. Heal: the
stale leader sees the higher term, steps down, truncates `x=doomed`, adopts
`x=2`.

**What it proves:** "the leader accepted my write" is worth *nothing*. Only
majority replication (= commitment) makes a write real. No split brain: the
minority side can neither commit nor elect.

**Watch in the trace:** `rpc_dropped` events piling up on both sides of the
partition; on heal, an `append_reject` → `log_truncate` on the stale leader
— the exact moment its alternate history is erased.

## 4. `log-divergence` — conflict detection and repair

**Story:** isolate a 3-node cluster's leader entirely. Feed it `ghost=1`,
`ghost=2` (it appends them; they can never commit). The other two elect a new
leader and commit `good=yes`. Heal. The new leader's AppendEntries
consistency check fails on the rogue node; the `conflictIndex`/`conflictTerm`
hints walk `nextIndex` back; the divergent suffix is truncated and replaced.

**What it proves:** the Log Matching property is actively *enforced*, not
assumed — and uncommitted entries are proposals, garbage-collected when their
proposer is deposed. Final check: `ghost` does not exist, on any node.

**Watch in the trace:** the repair sequence on heal: `append_reject` (term
mismatch at prevLogIndex) → leader's backoff → `log_truncate` → `append_ok`.

## 5. `snapshot-catchup` — when the log alone can't help

**Story:** kill a follower. Commit 12 entries, then force the survivors to
snapshot — which *truncates their logs*. Restart the follower: the entries it
needs no longer exist anywhere. The leader notices `nextIndex` is below its
snapshot floor and sends `InstallSnapshot` — the whole state machine in one
message — then resumes ordinary AppendEntries above it.

**What it proves:** compaction (§7) trades replay history for a state copy,
and the protocol has a second repair path for followers who fell off the end
of the log.

**Watch in the trace:** the restarted node's `snapshot_installed` ("state
machine replaced"), and its log floor jumping from 0 to the snapshot index.

## 6. `membership` — reconfiguring the cluster with the cluster

**Story:** grow 3→4 with `AddServer` (the newcomer starts *empty* and is
caught up automatically), then `RemoveServer` the **current leader**. The
leader must replicate its own eviction, commit it under the *new* majority,
and only then step down; the survivors elect a successor.

**What it proves:** membership is just another log entry (dissertation §4) —
one server at a time so old and new majorities always overlap, guarded by
(a) the leader's own-term no-op being committed and (b) one change in flight
at a time.

**Watch in the trace:** `config_change` at *append* time (before commit!) on
every node, the leader's `step_down` only after the config entry's `apply`.

---

## Reading the narration

```
STEP 3: KILLING the leader n3 (SIGKILL — a power-cord yank)
EXPECT: a new leader in a higher term among [n1 n2]
OBSERVED: n2 leads in term 2 (was 1) ✓
```

- `STEP` — an action the orchestrator just took (a real kill, a real RPC).
- `EXPECT` — the property Raft promises in this situation.
- `OBSERVED` — what the cluster actually reported, polled with a deadline
  (scenarios never sleep-and-hope; they poll until the property holds or a
  generous deadline expires).

Every scenario leaves the per-node narration in `data/<id>.log` — after a
run, skim those to see the same story from each node's point of view.
