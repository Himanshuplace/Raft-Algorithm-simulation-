// raft.go — the core Raft object: Figure 2's state, role transitions, the
// election ticker, the applier, and the client submit path.
//
// ─── The concurrency contract (read this before anything else) ──────────────
//
// One node runs these goroutines:
//
//	ticker      — wakes every opts.TickInterval, starts elections on timeout
//	applier     — applies committed entries to the KV machine, answers clients
//	replicators — one per peer, leaders only (see replication.go)
//	vote senders— short-lived, one per peer per election (see election.go)
//	transport   — accept loop + one goroutine per inbound connection
//
// ALL shared state is guarded by ONE mutex, rf.mu. The iron rule:
//
//	NEVER hold rf.mu across network I/O.
//
// Every RPC-sending goroutine follows the same shape: lock → copy args →
// unlock → send (slow!) → lock → REVALIDATE (am I still leader? same term?)
// → act on reply. The revalidation step exists because the world may have
// moved on during the send: we might have been deposed, the log truncated,
// the peer removed. Forgetting it is the #1 source of Raft bugs.
//
// The one deliberate exception: persist() does file I/O under the lock.
// Correctness demands state is durable BEFORE we answer an RPC (a node that
// votes, crashes, forgets, and votes again elects two leaders); doing it
// under the lock is the simplest way to guarantee ordering. Production
// systems pipeline this — see GUIDE.md.
package raft

import (
	"log"
	"math/rand"
	"os"
	"sync"
	"time"
)

// Roles. Strings so they read nicely in JSON status and trace events.
const (
	Follower  = "follower"
	Candidate = "candidate"
	Leader    = "leader"
)

// Options are the timing/size knobs. Real-process clusters use the defaults;
// fake-transport unit tests shrink them to run fast.
type Options struct {
	ElectionTimeoutMin time.Duration // §5.2: randomized in [Min,Max) to break split votes
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration // must be << ElectionTimeoutMin (we use ~1/4)
	TickInterval       time.Duration // how often the ticker checks the election clock
	SnapshotThreshold  int           // take a snapshot once the live log exceeds this many bytes
}

// DefaultOptions: election 400–800 ms vs 100 ms heartbeats gives a 4–8×
// safety margin, so a healthy leader is never falsely suspected even on a
// loaded laptop. The snapshot threshold is deliberately tiny so that demos
// actually exercise compaction.
func DefaultOptions() Options {
	return Options{
		ElectionTimeoutMin: 400 * time.Millisecond,
		ElectionTimeoutMax: 800 * time.Millisecond,
		HeartbeatInterval:  100 * time.Millisecond,
		TickInterval:       20 * time.Millisecond,
		SnapshotThreshold:  1024,
	}
}

// Transport is the one seam between the algorithm and the outside world.
// The real implementation is NDJSON-over-TCP (transport.go); tests swap in an
// in-memory fake with partition/delay knobs (transport_fake.go). Raft itself
// cannot tell the difference — which is exactly what makes it testable.
type Transport interface {
	// Send delivers one request and waits for the response (or an error —
	// Raft treats every error the same way: as silence, per the paper).
	Send(toID, addr string, env *Envelope) (*Response, error)
}

// Config wires up one node.
type Config struct {
	ID        string            // "n1", "n2", ...
	Addr      string            // our own listen address, advertised to peers
	Peers     map[string]string // BOOTSTRAP cluster config (id→addr); disk state overrides it
	DataDir   string            // where raft-state.json / snapshot.json live
	Transport Transport
	Tracer    *Tracer // nil = tracing off
	Logger    *log.Logger
	Opts      Options
}

// waiter is a parked client request: the applier completes it when (if!) the
// entry at its index commits. expectTerm detects the entry being overwritten
// by a different leader's entry at the same index.
type waiter struct {
	expectTerm uint64
	ch         chan ClientReply
}

// Raft is one consensus participant. Field groups mirror Figure 2.
type Raft struct {
	mu        sync.Mutex
	applyCond *sync.Cond // signaled when commitIndex advances past lastApplied

	// Identity & plumbing (immutable after New)
	id        string
	addr      string
	dataDir   string
	opts      Options
	transport Transport
	tracer    *Tracer
	logger    *log.Logger

	// ── Persistent state (Figure 2) — call persistLocked() after mutating ──
	currentTerm uint64
	votedFor    string // "" = none this term
	log         raftLog

	// ── Volatile state (all servers) ──
	commitIndex     uint64
	lastApplied     uint64
	role            string
	leaderHint      string // last known leader, handed to clients for redirects
	electionResetAt time.Time
	electionTimeout time.Duration // re-randomized at every reset (§5.2)

	// ── Volatile state (leaders, §5.3) — reinitialized on every election ──
	nextIndex   map[string]uint64        // next entry to send to each peer
	matchIndex  map[string]uint64        // highest entry known replicated on each peer
	noopIndex   uint64                   // index of our own-term no-op (membership guard a)
	replTrigger map[string]chan struct{} // kick channels for replicator goroutines

	// ── Membership ──
	config         map[string]string // CURRENT cluster (latest config entry in log, or snapshot's, or bootstrap)
	configIndex    uint64            // log index that config came from; ≤ commitIndex means "no change in flight"
	snapshotConfig map[string]string // config recorded in our snapshot (fallback after truncation)

	// ── Simulated firewall (admin-controlled partitions) ──
	blockedPeers map[string]bool

	// ── State machine ──
	kv *KVStore

	// ── Client/membership requests waiting for commit ──
	waiters       map[uint64]waiter
	configWaiters map[uint64]chan MembershipReply

	dead bool // set by Kill(); every long-running loop checks it
}

// NewRaft restores a node from disk (or bootstraps a fresh one) but does not
// start any goroutines — call Start() once the transport is listening.
//
// Restart sequence (order matters!):
//  1. snapshot   → machine state, log boundary, membership at that point
//  2. raft-state → term, vote, and the live log suffix
//  3. lastApplied = commitIndex = snapshot boundary (committed-ness is NOT
//     persisted; it is rediscovered from the next leader's AppendEntries,
//     which is safe precisely because commitIndex only ever moves forward
//     over entries that a majority already has)
func NewRaft(cfg Config) (*Raft, error) {
	if cfg.Logger == nil {
		cfg.Logger = log.New(os.Stderr, "", log.Ltime|log.Lmicroseconds)
	}
	opts := cfg.Opts
	if opts.TickInterval == 0 {
		opts = DefaultOptions()
	}

	rf := &Raft{
		id:            cfg.ID,
		addr:          cfg.Addr,
		dataDir:       cfg.DataDir,
		opts:          opts,
		transport:     cfg.Transport,
		tracer:        cfg.Tracer,
		logger:        cfg.Logger,
		role:          Follower,
		nextIndex:     map[string]uint64{},
		matchIndex:    map[string]uint64{},
		replTrigger:   map[string]chan struct{}{},
		blockedPeers:  map[string]bool{},
		kv:            NewKVStore(),
		waiters:       map[uint64]waiter{},
		configWaiters: map[uint64]chan MembershipReply{},
	}
	rf.applyCond = sync.NewCond(&rf.mu)

	// Bootstrap membership; superseded by anything we find on disk.
	rf.config = map[string]string{}
	for id, addr := range cfg.Peers {
		rf.config[id] = addr
	}
	rf.snapshotConfig = rf.config

	if err := rf.loadSnapshot(); err != nil { // step 1 (no-op if no snapshot file)
		return nil, err
	}
	if err := rf.loadState(); err != nil { // step 2 (no-op if no state file)
		return nil, err
	}
	// Step 3: everything in the snapshot is by definition committed & applied.
	rf.commitIndex = rf.log.lastIncludedIndex
	rf.lastApplied = rf.log.lastIncludedIndex

	// The log may contain config entries newer than the snapshot's config —
	// membership takes effect at APPEND time, so honor the newest one.
	rf.recomputeConfigLocked()

	rf.resetElectionTimerLocked()
	return rf, nil
}

// Start launches the long-running goroutines. Separate from NewRaft so tests
// and main() can finish wiring (e.g. transport dispatch) first.
func (rf *Raft) Start() {
	rf.mu.Lock()
	rf.trace("node_start", "node up: term="+itoa(rf.currentTerm)+" log=["+itoa(rf.log.firstIndex())+","+itoa(rf.log.lastIndex())+"] snapshot@"+itoa(rf.log.lastIncludedIndex), nil)
	rf.mu.Unlock()
	go rf.ticker()
	go rf.applier()
}

// Kill stops the node (tests + clean shutdown). Goroutines notice `dead` at
// their next wakeup; conds are broadcast so nobody sleeps through it.
func (rf *Raft) Kill() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.dead = true
	rf.applyCond.Broadcast()
	rf.failAllWaitersLocked(StatusTimeout)
	rf.triggerReplicationLocked() // wake replicators so they observe dead and exit
}

// ───────────────────────────── Role transitions ─────────────────────────────
//
// All three run with rf.mu held. They are the ONLY places `role` changes, so
// the whole state machine of the protocol is visible in three functions.

// becomeFollowerLocked is the §5.1 rule "if RPC term > currentTerm, update
// currentTerm and convert to follower", and also plain step-down (same term,
// e.g. candidate discovering a leader).
func (rf *Raft) becomeFollowerLocked(term uint64, leaderHint string) {
	wasLeader := rf.role == Leader
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = "" // a new term means a fresh vote (§5.2)
		rf.persistLocked()
	}
	rf.role = Follower
	if leaderHint != "" {
		rf.leaderHint = leaderHint
	}
	if wasLeader {
		// Parked clients would otherwise wait forever: their entries may
		// never commit now. Fail fast — dedup makes their retries safe.
		rf.failAllWaitersLocked(StatusNotLeader)
		rf.triggerReplicationLocked() // replicators see role!=Leader and exit
		rf.trace("step_down", "stepped down from leader in term "+itoa(rf.currentTerm), nil)
	} else {
		rf.trace("become_follower", "follower in term "+itoa(rf.currentTerm)+" (leader hint: "+orNone(rf.leaderHint)+")", nil)
	}
	rf.resetElectionTimerLocked()
}

// becomeLeaderLocked runs the §5.3 "when a leader first comes to power"
// initialization, plus two things the paper's figure omits:
//   - append a NO-OP in our own term. Until something from THIS term commits,
//     the Figure 8 rule forbids committing anything at all, and membership
//     changes are unsafe (dissertation §4). The no-op unblocks both, fast.
//   - spin up one replicator goroutine per peer.
func (rf *Raft) becomeLeaderLocked() {
	rf.role = Leader
	rf.leaderHint = rf.id

	// nextIndex starts optimistically at the end of OUR log; AppendEntries
	// consistency checks walk it back to wherever each follower really is.
	for peer := range rf.config {
		if peer == rf.id {
			continue
		}
		rf.nextIndex[peer] = rf.log.lastIndex() + 1
		rf.matchIndex[peer] = 0
	}

	noop := rf.log.append(LogEntry{Term: rf.currentTerm, Type: EntryNoop})
	rf.noopIndex = noop.Index
	rf.persistLocked()

	rf.trace("become_leader", "WON election for term "+itoa(rf.currentTerm)+", appended no-op @"+itoa(noop.Index), nil)

	for peer := range rf.config {
		if peer != rf.id {
			rf.startReplicatorLocked(peer)
		}
	}
	rf.triggerReplicationLocked()
	rf.maybeAdvanceCommitLocked() // single-node cluster commits instantly
}

// ─────────────────────────────── The ticker ────────────────────────────────

// ticker is the election clock: every TickInterval it checks whether we have
// heard from a valid leader recently. The actual timeout is randomized per
// reset (§5.2) so two nodes rarely time out together — and when they do
// (split vote), the NEXT round's fresh randomness breaks the tie.
func (rf *Raft) ticker() {
	for {
		time.Sleep(rf.opts.TickInterval)
		rf.mu.Lock()
		if rf.dead {
			rf.mu.Unlock()
			return
		}
		_, inCluster := rf.config[rf.id]
		if rf.role != Leader && inCluster && time.Since(rf.electionResetAt) >= rf.electionTimeout {
			rf.trace("election_timeout", "no leader heard for "+rf.electionTimeout.String()+" — starting election", nil)
			rf.startElectionLocked() // election.go; sends RPCs WITHOUT the lock
		}
		rf.mu.Unlock()
	}
}

// resetElectionTimerLocked restarts the clock with fresh randomness. Called
// ONLY on the three events §5.2 allows: granting a vote, hearing from the
// current leader (AppendEntries/InstallSnapshot), and starting an election.
// Resetting anywhere else delays failure detection.
func (rf *Raft) resetElectionTimerLocked() {
	rf.electionResetAt = time.Now()
	spread := rf.opts.ElectionTimeoutMax - rf.opts.ElectionTimeoutMin
	rf.electionTimeout = rf.opts.ElectionTimeoutMin + time.Duration(rand.Int63n(int64(spread)))
}

// ─────────────────────────────── The applier ───────────────────────────────

// applier is the bridge from "committed" to "visible": it sleeps until
// commitIndex moves past lastApplied, applies entries IN ORDER to the KV
// machine, answers any client parked on that index, and finally considers
// taking a snapshot. It is the only writer of lastApplied and the only
// caller of kv.Apply — so the state machine itself needs no locking story.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for {
		for !rf.dead && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.dead {
			return
		}
		for rf.lastApplied < rf.commitIndex {
			next := rf.lastApplied + 1
			if next < rf.log.firstIndex() {
				// An InstallSnapshot moved the floor while we slept; the
				// snapshot already contains the effects of these entries.
				rf.lastApplied = rf.log.lastIncludedIndex
				continue
			}
			e := rf.log.entryAt(next)
			var reply ClientReply
			switch e.Type {
			case EntryCommand:
				reply = rf.kv.Apply(*e.Command) // dedup lives inside Apply
				rf.trace("apply", "applied "+e.Command.Op+"("+e.Command.Key+") @"+itoa(e.Index), nil)
			case EntryNoop:
				rf.trace("apply", "applied no-op @"+itoa(e.Index), nil)
			case EntryConfig:
				// Membership took effect at APPEND time; commit just makes it
				// permanent and lets the next change proceed (guard b).
				rf.trace("apply", "config @"+itoa(e.Index)+" committed: "+cfgString(e.Config), nil)
				if w, ok := rf.configWaiters[e.Index]; ok {
					delete(rf.configWaiters, e.Index)
					w <- MembershipReply{Status: StatusOK}
				}
				// A leader that removed ITSELF keeps serving until the change
				// commits (someone must replicate it!), then bows out.
				if _, in := rf.config[rf.id]; !in && rf.role == Leader {
					rf.trace("step_down", "removed from cluster by committed config — stepping down", nil)
					rf.becomeFollowerLocked(rf.currentTerm, "")
				}
			}
			rf.lastApplied = next

			if w, ok := rf.waiters[next]; ok {
				delete(rf.waiters, next)
				if e.Term == w.expectTerm {
					reply.LeaderHint = rf.leaderHint
					w.ch <- reply
				} else {
					// Same index, different term: the client's entry was
					// truncated and overwritten by another leader. Theirs
					// did NOT happen — tell them to retry.
					w.ch <- ClientReply{Status: StatusNotLeader, LeaderHint: rf.leaderHint}
				}
			}
		}
		rf.maybeSnapshotLocked() // snapshot.go: compact if the log got fat
	}
}

// ─────────────────────────── Client entry point ────────────────────────────

// Submit is what a leader does with a client command: append → replicate →
// wait for the applier to report commitment. Returns immediately with
// not_leader (+ a hint) when we are not the leader; the orchestrator's client
// follows hints until it finds the real one.
func (rf *Raft) Submit(cmd Command) ClientReply {
	rf.mu.Lock()
	if rf.dead {
		rf.mu.Unlock()
		return ClientReply{Status: StatusTimeout}
	}
	if rf.role != Leader {
		hint := rf.leaderHint
		rf.mu.Unlock()
		return ClientReply{Status: StatusNotLeader, LeaderHint: hint}
	}

	e := rf.log.append(LogEntry{Term: rf.currentTerm, Type: EntryCommand, Command: &cmd})
	rf.persistLocked()
	rf.trace("client_request", cmd.Op+"("+cmd.Key+") from "+cmd.ClientID+" appended @"+itoa(e.Index), nil)

	ch := make(chan ClientReply, 1) // buffered: applier must never block on a gone client
	rf.waiters[e.Index] = waiter{expectTerm: e.Term, ch: ch}
	rf.triggerReplicationLocked()
	rf.maybeAdvanceCommitLocked() // single-node cluster: commit right now
	rf.mu.Unlock()

	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		rf.mu.Lock()
		delete(rf.waiters, e.Index)
		rf.mu.Unlock()
		return ClientReply{Status: StatusTimeout}
	}
}

// failAllWaitersLocked answers every parked client with `status`. Used on
// step-down and shutdown. Safe because retries are deduplicated.
func (rf *Raft) failAllWaitersLocked(status string) {
	for idx, w := range rf.waiters {
		delete(rf.waiters, idx)
		w.ch <- ClientReply{Status: status, LeaderHint: rf.leaderHint}
	}
	for idx, ch := range rf.configWaiters {
		delete(rf.configWaiters, idx)
		ch <- MembershipReply{Status: status, LeaderHint: rf.leaderHint}
	}
}

// ───────────────────────────────── Status ──────────────────────────────────

// Status snapshots everything the REPL's `status` table and the visualizer's
// GetStatus poller want to show.
func (rf *Raft) Status() StatusReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	cfg := make(map[string]string, len(rf.config))
	for k, v := range rf.config {
		cfg[k] = v
	}
	blocked := make([]string, 0, len(rf.blockedPeers))
	for p := range rf.blockedPeers {
		blocked = append(blocked, p)
	}
	return StatusReply{
		ID: rf.id, Addr: rf.addr,
		Term: rf.currentTerm, Role: rf.role,
		LeaderHint: rf.leaderHint, VotedFor: rf.votedFor,
		CommitIndex: rf.commitIndex, LastApplied: rf.lastApplied,
		LogFirstIndex: rf.log.firstIndex(), LogLastIndex: rf.log.lastIndex(),
		SnapshotLastIndex: rf.log.lastIncludedIndex, SnapshotLastTerm: rf.log.lastIncludedTerm,
		Config: cfg, BlockedPeers: blocked,
	}
}

// SetBlockedPeers replaces the firewall set — the partition mechanism.
// Outbound RPCs to blocked peers are dropped in sendRPC (election.go);
// inbound envelopes from them are dropped in server.go's dispatch.
func (rf *Raft) SetBlockedPeers(peers []string) []string {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.blockedPeers = map[string]bool{}
	for _, p := range peers {
		rf.blockedPeers[p] = true
	}
	out := append([]string{}, peers...)
	rf.trace("config_change", "firewall now blocking "+orNone(joinStrings(peers)), nil)
	return out
}

// ────────────────────────────── tiny helpers ───────────────────────────────

func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

func joinStrings(ss []string) string {
	out := ""
	for i, s := range ss {
		if i > 0 {
			out += ","
		}
		out += s
	}
	return out
}

func cfgString(cfg map[string]string) string {
	out := "{"
	first := true
	for id := range cfg {
		if !first {
			out += ","
		}
		out += id
		first = false
	}
	return out + "}"
}
