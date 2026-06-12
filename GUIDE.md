# The Raft Guide

*A reading companion for this repository: the ideas first, then the code,
file by file, in both Go and Rust.*

This guide assumes you can read Go or Rust, and nothing about distributed
systems. It is long on purpose — it is the textbook half of the repo. The
other half is the source code, which carries the line-by-line explanation in
its comments; this document gives you the map so those comments land.

**How to study (suggested loop):**

1. Read a concept section here (Part I).
2. Read the matching source file(s) — Part II tells you the order and what to
   look for in each.
3. *Watch it happen*: `scripts/run-visual.sh`, open http://127.0.0.1:8080,
   make the thing occur (kill a leader, partition the network), then scrub
   the timeline and follow the highlighted source lines.
4. Run the matching scenario (`raftctl scenario ...`) and read its narration.

---

# Part I — The ideas

## 1. The problem Raft solves

Take any deterministic program — here, a tiny key→value store. Run one copy
and a crash loses it. Run five copies and you have a worse problem: keeping
five machines *identical* while clients fire writes at them and the network
reorders, drops, and delays messages.

The classic answer is the **replicated state machine**: don't replicate the
*state*, replicate the *inputs*. If every replica executes the same commands
in the same order, determinism makes the states identical for free. So the
whole problem reduces to one core task:

> All replicas must agree on a single, growing sequence of commands — **the
> log** — despite crashes and network failures.

That agreement problem is *consensus*. Raft is a consensus algorithm
designed (in 2013, by Ongaro & Ousterhout) with an unusual primary goal:
**understandability**. It decomposes the problem into three pieces that you
can hold in your head separately:

- **Leader election** — one node at a time is in charge (§2–3 below).
- **Log replication** — the leader imposes its log on everyone (§4–5).
- **Safety** — rules ensuring the pieces can never disagree (§6).

One non-negotiable constraint shapes everything: **majorities**. Every
decision (an election, a commit) requires acknowledgment from a strict
majority of the cluster (3 of 5, 2 of 3). Why majorities? Because any two
majorities **overlap** in at least one node. That single shared node is how
information is forced to flow between any two decisions — it is the load-
bearing trick of the entire algorithm, and you will see it invoked again and
again below.

A 5-node cluster therefore tolerates 2 simultaneous failures; 3 nodes
tolerate 1. A side without a majority can't decide *anything* — which is
precisely what prevents a partitioned cluster from splitting its brain.

## 2. Terms: the logical clock

Raft chops time into **terms**, numbered forever upward. Each term begins
with an election; at most one leader ever wins a given term. Terms are
Raft's logical clock: every message carries the sender's term, and every
node remembers the highest term it has seen (`currentTerm`).

Two rules, applied mechanically everywhere, keep the whole cluster's sense
of time coherent:

- See a message with a **higher** term → adopt that term immediately and
  become a follower (whatever you were doing is obsolete).
- See a message with a **lower** term → reject it and tell the sender your
  term (the sender is living in the past; your reply retires it).

Watch for this pair at the top of *every* RPC handler in the code. A deposed
leader that was partitioned away rejoins, hears one current-term message,
and instantly knows to stand down — no negotiation needed.

## 3. Leader election (§5.2 of the paper)

Every node is always in one of three roles:

```
                 times out, starts election        wins majority
   FOLLOWER ───────────────────────────► CANDIDATE ─────────────► LEADER
       ▲                                    │   │                    │
       │   sees current leader's heartbeat  │   │ sees higher term / │
       └────────────────────────────────────┘   └─── current leader ─┘
```

Followers are passive. A leader asserts its authority with periodic
**heartbeats** (empty AppendEntries, every 100 ms here). Each follower runs
an **election timer** (randomized, 400–800 ms here): hear nothing
leader-like for that long, and you assume the leader is dead:

1. Increment `currentTerm`; become candidate; vote for yourself.
2. Send `RequestVote` to every peer.
3. Majority of votes → leader. Higher term seen → follower. Timeout with no
   winner → loop: new term, new election.

Each node grants **at most one vote per term** (persisted to disk!) —
first-come, first-served. That alone yields **Election Safety**: two
majorities in the same term would have to share a voter, and that voter only
voted once. At most one leader per term, ever.

What about ties — two candidates splitting the vote so nobody wins? That's
where the *randomized* timeout earns its keep: the next round re-rolls every
node's timer, so someone almost surely starts alone, gets votes before
rivals wake up, and wins. Ties are possible but unstable; each one merely
burns a term number. (`raftctl scenario split-vote` makes this happen on
purpose.)

There is a second condition for granting a vote — a log-freshness check —
but it belongs to the safety story, so it waits until §6.

## 4. Log replication (§5.3)

The log is an array of entries; each entry holds a command, the **term** in
which a leader created it, and its **index** (1-based position). All
authority flows one way: clients talk to the leader, the leader appends to
its own log and replicates outward via `AppendEntries`. Followers never
accept writes from anyone else.

When a follower confirms it stored entries up to index *i*, the leader notes
it (`matchIndex[follower] = i`). Once a **majority** stores index *i*, entry
*i* is **committed** — at this point and not before, it is permanent. The
leader advances its `commitIndex`, applies the entry to its KV store,
answers the client, and piggybacks the new `commitIndex` on subsequent
AppendEntries so followers apply it too.

So an entry's life is: *appended* (a proposal, revocable!) → *committed*
(a majority has it, irrevocable) → *applied* (visible in the state machine).
Most of Raft's subtlety lives in the gap between appended and committed.

**The consistency check.** Logs on different nodes can diverge (a leader
crashes after appending locally but before replicating). Raft repairs
divergence with one elegant mechanism: every AppendEntries carries the index
and term of the entry *just before* the new ones (`prevLogIndex`,
`prevLogTerm`). The follower accepts only if its own log has that exact
entry. This single check gives the **Log Matching Property** by induction:

> If two logs contain an entry with the same index and term, the logs are
> identical up to and including that entry.

When the check fails, the leader walks that follower's `nextIndex`
backwards and retries, until it finds the last point of agreement — then
overwrites everything after it. The follower's divergent suffix (always
uncommitted — see §6) is truncated. Our implementation uses the paper's
*fast backoff* refinement: the rejection carries `conflictTerm` /
`conflictIndex` hints so the leader skips a whole term of conflict per
round-trip instead of one entry. (`scenario log-divergence` shows a full
divergence-and-repair cycle.)

## 5. The commit rule, and the Figure 8 trap (§5.4.2)

"Majority stores it = committed" has one lethal exception, illustrated by
the paper's Figure 8: a leader must **never count replicas to commit an
entry from an older term**. An old-term entry can sit on a majority and
*still* be overwritten by a later leader (one that won an election on a
majority not containing that entry, legally — see §6). If we had announced
it committed, we would now be un-committing applied state. Catastrophe.

So the rule is: the leader only advances `commitIndex` at entries **of its
own term**; older entries beneath become committed *implicitly*, shielded by
the own-term entry above them. And because a freshly elected leader may have
nothing of its own term to commit yet, every new leader immediately appends
a **no-op entry** in its new term. That no-op is load-bearing: it unblocks
commitment of inherited entries, and (later) gates membership changes.

This is the single most commonly-botched detail in Raft implementations.
In this repo it is `maybeAdvanceCommitLocked` (one `if` with a long comment)
and the `TestNoCommitOfOldTermByCounting` test that builds the dangerous
shape surgically.

## 6. Why it's safe: the voting restriction (§5.4.1)

One question decides everything: *can a new leader be missing a committed
entry?* If yes, it would impose its incomplete log on everyone (leaders
never back down), erasing committed data.

Raft's answer is the **election restriction** — the second vote condition
promised in §3. A voter denies its vote to any candidate whose log is less
*up-to-date* than its own, where:

> log A is more up-to-date than log B ⇔ A's last entry has a higher term,
> or the same term and a higher index.

Now stack the majorities: a committed entry lives on a majority; a winning
candidate got votes from a majority; the two majorities share a node. That
shared voter *has* the committed entry, and it refused anyone behind its own
log — so the winner's log is at least as up-to-date, and (with the §5
commit rule sharpening the argument) provably *contains* every committed
entry. This is the **Leader Completeness Property**: committed entries flow
forward into every future leadership, forever. From it follows what clients
actually care about, **State Machine Safety**: no two nodes ever apply
different commands at the same index.

Note the beautiful economy: data never flows *backwards* to a new leader.
Election eligibility alone guarantees the new leader already has everything
that matters. Uncommitted entries on other nodes? Disposable proposals,
truncated on contact (§4). `scenario stale-leader` stages exactly this drama.

## 7. Persistence: the three things a node must never forget

Crashes erase memory. Figure 2 marks exactly three fields persistent, each
backing a *promise* whose forgetting breaks the majority-overlap arguments:

| field | the promise | if forgotten |
|---|---|---|
| `votedFor` | "I voted (once) in term T" | re-vote after restart → two majorities in T → two leaders in one term |
| `currentTerm` | "I have seen term T" | regress into the past, accept deposed leaders' writes |
| the log | "I acked these entries" | a "majority" that counted you silently shrinks below majority |

The discipline in the code: persist **before** answering the RPC that
created the obligation (`persistLocked` is called before every reply that
granted a vote, adopted a term, or appended entries). The write itself is
crash-atomic: temp file → fsync → rename → fsync directory, so a power cut
yields either the old state or the new — never shreds.

Equally instructive is what is **not** persisted: `commitIndex` and
`lastApplied`. They are *derivable* — after restart the next AppendEntries
re-teaches commitIndex, which is safe precisely because committed entries
are on a majority and (§6) every future leader has them. Forgetting a fact
someone else can re-derive for you is free; forgetting a promise is fatal.
That asymmetry is the entire theory of crash recovery in one sentence.

(Real systems append to a write-ahead log and batch fsyncs rather than
rewriting one JSON file per mutation — same guarantees, different constant
factor. See Part IV.)

## 8. Snapshots: forgetting the log safely (§7)

The log grows forever; replaying a year of `put`s to recover a 3-key map is
absurd. Once entries are **applied**, the state machine itself is a perfect
compressed summary of them. So periodically each node, independently:

1. serializes its state machine (including the dedup table! — §10) plus the
   boundary (`lastIncludedIndex/Term`) plus the membership at that point,
2. writes it durably (same atomic dance),
3. **truncates** the log prefix it covers.

Order matters: snapshot durable *first*, truncate second — the reverse loses
data on a crash between the two.

The price appears when a follower is so far behind that the entries it needs
have been truncated away. AppendEntries cannot repair it anymore; the leader
ships its entire snapshot in one `InstallSnapshot` RPC, the follower replaces
its world wholesale, and ordinary replication resumes above the boundary.
(`scenario snapshot-catchup` constructs exactly this.)

The annoying engineering consequence: "Raft index" no longer equals "array
position" — everything below the boundary is gone. Both implementations
quarantine that arithmetic inside one file (`log.go` / `log.rs`) so the other
files never do offset math. When you write your own Raft, steal this idea.

## 9. Membership changes: one server at a time

Clusters need to grow and shrink *without stopping*. The danger: switch from
{A,B,C} to {A,B,C,D,E} carelessly and for a moment {A,B} is a majority of
the old config while {C,D,E} is a majority of the new — two disjoint
majorities, two leaders, split brain.

The fix used here (dissertation chapter 4, simpler than the paper's joint
consensus): change membership **one server at a time**. Any single-server
change leaves old and new majorities overlapping (check it: 3-of-5 and
3-of-4 must share a node), so the standard arguments keep working through
the transition.

Mechanics, with three subtleties:

- A config change is **just a log entry** carrying the complete new member
  map — agreed upon by the very machinery it reconfigures.
- It takes effect on each node **when appended, not when committed**.
  Waiting for commit would be circular: the new config defines the majority
  that commits it. (Corollary the code must handle: truncating a config
  entry must *revert* the config — see `recomputeConfigLocked`.)
- Two guards before a leader may start a change:
  - **guard a:** it has committed an entry of its own term (the no-op from
    §5). A 2015 bug-hunt found the original single-server algorithm unsafe
    without this.
  - **guard b:** the previous config entry is committed — only one change in
    flight, ever. Two concurrent changes recreate the disjoint-majority
    disaster that one-at-a-time was meant to kill.

Spiciest case, staged in `scenario membership`: the leader removing
*itself*. It must keep leading until its own eviction commits (someone has
to replicate it!), counting a majority of the *new* config — which no longer
includes itself — and only then step down.

## 10. Clients: exactly-once, and honest reads

**Writes.** A client whose request times out retries — but the first attempt
may have committed (the reply got lost, not the write). Re-executing would
double-apply. So every command carries a `clientId` + `seq`, and the state
machine remembers each client's latest seq and reply: a retry of an applied
command gets the *remembered* reply, not a second execution. The dedup table
is part of machine state, so it rides inside snapshots — restore a node from
snapshot and it still refuses the replay.

**Reads.** Tempting: leader answers `get` straight from its local map. Wrong:
a deposed leader that hasn't noticed yet would serve stale data. The honest
baseline used here: **reads go through the log too.** By the time a `get` is
applied, the node provably led at that log position — the answer is
linearizable. Cost: a round of consensus per read. Production systems use
ReadIndex or leader leases to elide it (Part IV).

---

# Part II — Reading the code

The two implementations are deliberate mirrors: same files, same function
names (`camelCase` vs `snake_case`), same comments adapted per language. Read
one language end-to-end, then skim the other to see the idioms shift — or
read them side by side, file by file.

Recommended order (top of each file has the full essay; this table is the
itinerary):

| # | Go | Rust | what to look for |
|---|---|---|---|
| 0 | `docs/protocol.md` | (same) | the envelope framing; try the `nc` one-liner against a live node |
| 1 | `go/raft/messages.go` | `rust/src/messages.rs` | every RPC as a struct; Figure 2's argument tables made literal. Rust: `#[serde(rename_all="camelCase")]` keeps the wire identical |
| 2 | `go/raft/log.go` | `rust/src/log.rs` | the index↔position quarantine (§8); entries carry their own `Index` and self-check |
| 3 | `go/raft/raft.go` | `rust/src/raft.rs` | **read the header essay first** — the concurrency contract everything obeys; the three role transitions; ticker, applier, Submit |
| 4 | `go/raft/election.go` | `rust/src/election.rs` | both halves of §3+§6: `startElection`'s lock→copy→unlock→send→relock→revalidate shape, and the two vote gates in the handler |
| 5 | `go/raft/replication.go` | `rust/src/replication.rs` | the heart. Per-peer replicators; heartbeat = empty AppendEntries; conflict fast-backoff; `maybeAdvanceCommit` = the Figure 8 rule |
| 6 | `go/raft/kv.go` | `rust/src/kv.rs` | how small the actual "application" is; the dedup table (§10) |
| 7 | `go/raft/persist.go` | `rust/src/persist.rs` | the three promises (§7); atomic file replace; *why commitIndex is absent* |
| 8 | `go/raft/snapshot.go` | `rust/src/snapshot.rs` | the durable-then-truncate ordering; both ends of InstallSnapshot |
| 9 | `go/raft/membership.go` | `rust/src/membership.rs` | guards a & b as two `if`s; config-at-append; truncation reverting config |
| 10 | `go/raft/transport.go`, `server.go` | `rust/src/transport.rs`, `server.rs` | the whole "RPC framework" in ~150 lines; the firewall's two halves; why every network failure collapses to silence |
| 11 | `go/raft/trace.go` + `visualise/` | `rust/src/trace.rs` | how the debugger UI gets file:line for every event; drop-don't-block tracing |
| 12 | `go/raft/transport_fake.go` + `*_test.go` | `rust/src/transport_fake.rs` + `rust/tests/` | scripting failures deterministically; every Part I claim has a test here |
| 13 | `go/orchestrator/` | `rust/src/orchestrator/` | real processes, REPL, the six scenarios |

A few cross-cutting things to notice as you read:

**The lock discipline.** One mutex guards a node's entire state, and *no one
holds it across network or disk I/O* (sole exception: `persist`, on
purpose — its comment explains the tension). Every sender follows
lock→copy→unlock→send→relock→**revalidate**. The revalidation step — "am I
still leader? still the same term?" — exists because the world moves while
you're on the wire; forgetting it is the classic Raft race. The pattern
appears identically ~6 times across both languages; by the third you'll see
the algorithm *through* it.

**Silence as the only failure.** `sendRPC` returns a bare boolean; the fake
and real transports collapse refused/timeout/EOF/firewalled into "no". Raft
is proven in a model where you cannot distinguish a dead peer from a slow
one — so the code never tries. All retry is protocol-level: the next
heartbeat, the next election.

**Where the asymmetry lives.** Almost everything is symmetric peer code; the
leader's privilege is concentrated in exactly two places: replicators
(replication.go) and `Submit`/membership entry points. Everything else
reacts.

## The visual debugger, briefly

Every interesting step calls `trace(...)`, which captures **its own source
location** (`runtime.Caller` in Go, `file!()`/`line!()` in Rust), a prose
explanation, and a full state snapshot, and streams it (NDJSON over one TCP
connection, never blocking the algorithm) to `visualise/server`, which fans
it out to the browser over SSE. The UI (`visualise/web/app.js`) is one
deliberate idea: *the event list is a log, and every view is a deterministic
reduction of its prefix* — select event N and the cluster diagram shows the
world as of N. Yes, the debugger for the replicated-log algorithm is itself
a replicated-log reducer. Read its header comment after you've read
`raft.go`; the rhyme is intentional.

---

# Part III — The same algorithm in two languages

The mirroring makes the language differences pop. The recurring ones:

| concern | Go | Rust |
|---|---|---|
| shared state | `rf.mu sync.Mutex` next to the fields; discipline by convention | `Arc<Mutex<RaftState>>`; the compiler *forces* you through the lock — the borrow checker is the code reviewer |
| unlock | `defer rf.mu.Unlock()` at the top | `MutexGuard` drops at end of scope; early `drop(guard)` = early unlock (you'll see it before every `send`) |
| waiting | `sync.Cond` (`applyCond.Wait()` in a loop) | `Condvar::wait_timeout` in a loop returning the guard |
| concurrency unit | goroutine (cheap, multiplexed) | `std::thread::spawn` (an OS thread — fine at ~7 per node) |
| replicator wakeup | buffered `chan struct{}` + `select` with timeout | `mpsc` + `recv_timeout(heartbeat)` |
| "value or not" | `(value, ok bool)` returns | `Option<u64>` — the compiler makes you unwrap honestly |
| errors | `error` returns checked with `if` | `Result` + `?`; transport errors map to `None`/silence the same way |
| JSON | struct tags `json:"term"` | `#[derive(Serialize)]` + serde renames — same bytes either way |
| polymorphic transport | `interface Transport` satisfied implicitly | `trait Transport` + `Box<dyn Transport>` implemented explicitly |
| client waiters | `map[uint64]chan ClientReply` | `HashMap<u64, mpsc::Sender<ClientReply>>` |

The deep takeaway after reading both: **the algorithm is untouched by the
language**. Terms, quorums, the commit rule, the voting restriction — every
line of Part I appears in both trees with the same shape. What changes is
who enforces the discipline: in Go, the comments and your self-control; in
Rust, the type system. (We deliberately skipped async Rust — tokio would
have added a second curriculum on top of Raft. Thread-per-peer reads almost
exactly like the goroutine code.)

# Part IV — Where to go from here

Each of these is a real production technique, a known delta from this
codebase, and a genuinely good exercise:

1. **PreVote** (dissertation §9.6). A partitioned node currently climbs
   terms futilely and disrupts the cluster on rejoin. PreVote asks "*would*
   you vote for me?" without incrementing the term first. Touches only
   election.go/.rs. (Watch the term counter spin during `partition` in the
   visualizer to see the disease.)
2. **ReadIndex / lease reads** (§6.4). Serve `get`s without log entries:
   confirm leadership with one heartbeat round (or a clock lease), then read
   locally at `commitIndex`. Compare read latency before/after in the REPL.
3. **Leadership transfer** (§3.10): graceful handoff — leader catches a
   target up, then tells it to start an election *now*. Makes `remove-server
   <leader>` seamless.
4. **A real WAL**: replace rewrite-the-JSON persistence with an append-only
   entry log with batched fsync. Measure `submit` latency improve.
5. **Chunked InstallSnapshot**: add the paper's `offset`/`done` fields and
   stream snapshots in pieces.
6. **Joint consensus** (§4.3 of the paper): the general membership-change
   mechanism — then appreciate how much code single-server saved you.
7. **Chaos-test it**: random kills/partitions/restarts in a loop against a
   linearizability checker (see Jepsen's writings) — the only test regime
   Raft implementations actually fear.

## References

- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm*
  (the Raft paper) — https://raft.github.io/raft.pdf
- Ongaro, *Consensus: Bridging Theory and Practice* (the dissertation —
  membership chapter 4, PreVote, leases) — https://github.com/ongardie/dissertation
- raft.github.io — the interactive visualization and the implementation zoo
- MIT 6.824 / 6.5840 labs — the course whose locking style `raft.go` follows
