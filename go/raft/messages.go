// messages.go — every type that crosses the wire.
//
// This file is the Go rendition of docs/protocol.md. The Rust twin is
// rust/src/messages.rs. The json struct tags here and the serde renames there
// MUST stay in lockstep: that is the contract that lets you talk to a Go node
// and a Rust node with the same bytes.
//
// Reading order hint (see GUIDE.md): read this file first — Raft is mostly a
// careful conversation between nodes, and these are the sentences they can say.
package raft

import "encoding/json"

// ---------------------------------------------------------------------------
// Log entries
// ---------------------------------------------------------------------------

// Entry types. Strings (not ints) on purpose: wire dumps stay human-readable.
const (
	EntryCommand = "command" // a client KV operation
	EntryNoop    = "noop"    // appended by a fresh leader to commit something in its own term (§5.4.2)
	EntryConfig  = "config"  // a cluster-membership change (dissertation §4)
)

// LogEntry is one slot in the replicated log.
//
// Index is stored INSIDE the entry even though it is derivable from the
// entry's position. After snapshotting truncates the log prefix, "position in
// the slice" and "Raft index" diverge by lastIncludedIndex; carrying the index
// in the entry makes that offset arithmetic checkable everywhere and makes
// wire/disk dumps self-describing.
type LogEntry struct {
	Index   uint64            `json:"index"`
	Term    uint64            `json:"term"`
	Type    string            `json:"type"`
	Command *Command          `json:"command,omitempty"` // set when Type == EntryCommand
	Config  map[string]string `json:"config,omitempty"`  // set when Type == EntryConfig: complete id→addr map
}

// Command is a state-machine operation submitted by a client.
// ClientID+Seq implement exactly-once semantics: the KV machine remembers the
// highest Seq applied per ClientID and the reply it produced, so a retried
// command is answered from memory instead of being applied twice.
type Command struct {
	Op       string `json:"op"` // "put" | "get" | "delete"
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID string `json:"clientId"`
	Seq      uint64 `json:"seq"`
}

// ---------------------------------------------------------------------------
// Envelope framing (docs/protocol.md §2–3)
// ---------------------------------------------------------------------------

// Envelope wraps every request: Type selects the handler, From identifies the
// sender (used by the simulated firewall), Body holds the RPC-specific args.
// Body stays as RawMessage so the transport can route without knowing every
// RPC's schema — only the handler decodes it.
type Envelope struct {
	Type string          `json:"type"`
	From string          `json:"from"`
	Body json.RawMessage `json:"body"`
}

// Response wraps every reply. OK=false means the RPC machinery itself failed
// (unknown type, bad JSON); application-level outcomes like "not_leader" are
// inside Body because they are valid answers, not transport failures.
type Response struct {
	OK    bool            `json:"ok"`
	Error string          `json:"error,omitempty"`
	Body  json.RawMessage `json:"body,omitempty"`
}

// RPC type names — the values of Envelope.Type.
const (
	MsgRequestVote     = "RequestVote"
	MsgAppendEntries   = "AppendEntries"
	MsgInstallSnapshot = "InstallSnapshot"
	MsgClientRequest   = "ClientRequest"
	MsgGetStatus       = "GetStatus"
	MsgSetBlockedPeers = "SetBlockedPeers"
	MsgAddServer       = "AddServer"
	MsgRemoveServer    = "RemoveServer"
	MsgForceSnapshot   = "ForceSnapshot"
	MsgExit            = "Exit"
)

// ---------------------------------------------------------------------------
// RequestVote RPC (§5.2)
// ---------------------------------------------------------------------------

type RequestVoteArgs struct {
	Term         uint64 `json:"term"`         // candidate's term
	CandidateID  string `json:"candidateId"`  // candidate requesting vote
	LastLogIndex uint64 `json:"lastLogIndex"` // index of candidate's last log entry (§5.4.1 up-to-date check)
	LastLogTerm  uint64 `json:"lastLogTerm"`  // term of candidate's last log entry
}

type RequestVoteReply struct {
	Term        uint64 `json:"term"`        // currentTerm, for candidate to update itself
	VoteGranted bool   `json:"voteGranted"` // true means candidate received vote
}

// ---------------------------------------------------------------------------
// AppendEntries RPC (§5.3) — also the heartbeat (empty Entries)
// ---------------------------------------------------------------------------

type AppendEntriesArgs struct {
	Term         uint64     `json:"term"`         // leader's term
	LeaderID     string     `json:"leaderId"`     // so followers can redirect clients
	PrevLogIndex uint64     `json:"prevLogIndex"` // index of entry immediately preceding Entries
	PrevLogTerm  uint64     `json:"prevLogTerm"`  // term of that entry — the Log Matching check
	Entries      []LogEntry `json:"entries"`      // empty for heartbeat
	LeaderCommit uint64     `json:"leaderCommit"` // leader's commitIndex
}

type AppendEntriesReply struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"` // true if follower matched PrevLogIndex/PrevLogTerm

	// Fast-backoff hints (the optimisation sketched at the end of §5.3).
	// On mismatch the follower reports the term it has at PrevLogIndex and the
	// first index of that term, letting the leader skip a whole term of
	// conflicting entries per round-trip instead of decrementing by one.
	ConflictIndex uint64 `json:"conflictIndex"`
	ConflictTerm  uint64 `json:"conflictTerm"`
}

// ---------------------------------------------------------------------------
// InstallSnapshot RPC (§7)
// ---------------------------------------------------------------------------

// Sent when the follower is so far behind that the entries it needs were
// already compacted away. The whole snapshot travels in one message — our KV
// snapshots are tiny; the paper's offset/done chunking is discussed in GUIDE.md.
type InstallSnapshotArgs struct {
	Term              uint64            `json:"term"`
	LeaderID          string            `json:"leaderId"`
	LastIncludedIndex uint64            `json:"lastIncludedIndex"` // snapshot replaces log up to and including this index
	LastIncludedTerm  uint64            `json:"lastIncludedTerm"`
	Config            map[string]string `json:"config"`  // membership at the snapshot point
	Machine           json.RawMessage   `json:"machine"` // opaque serialized state machine
}

type InstallSnapshotReply struct {
	Term uint64 `json:"term"`
}

// ---------------------------------------------------------------------------
// Client RPC (docs/protocol.md §5)
// ---------------------------------------------------------------------------

const (
	StatusOK        = "ok"
	StatusNotLeader = "not_leader"
	StatusTimeout   = "timeout"
)

// ClientRequestArgs is just a Command; the alias keeps call sites readable.
type ClientRequestArgs = Command

type ClientReply struct {
	Status     string `json:"status"` // ok | not_leader | timeout
	Value      string `json:"value,omitempty"`
	Found      bool   `json:"found,omitempty"`      // for get: did the key exist
	LeaderHint string `json:"leaderHint,omitempty"` // who we think is leader, for client retry
}

// ---------------------------------------------------------------------------
// Admin RPCs (docs/protocol.md §6)
// ---------------------------------------------------------------------------

type StatusReply struct {
	ID                string            `json:"id"`
	Addr              string            `json:"addr"`
	Term              uint64            `json:"term"`
	Role              string            `json:"role"`
	LeaderHint        string            `json:"leaderHint"`
	VotedFor          string            `json:"votedFor"`
	CommitIndex       uint64            `json:"commitIndex"`
	LastApplied       uint64            `json:"lastApplied"`
	LogFirstIndex     uint64            `json:"logFirstIndex"`
	LogLastIndex      uint64            `json:"logLastIndex"`
	SnapshotLastIndex uint64            `json:"snapshotLastIndex"`
	SnapshotLastTerm  uint64            `json:"snapshotLastTerm"`
	Config            map[string]string `json:"config"`
	BlockedPeers      []string          `json:"blockedPeers"`
}

type SetBlockedPeersArgs struct {
	Peers []string `json:"peers"`
}

type SetBlockedPeersReply struct {
	Blocked []string `json:"blocked"`
}

type AddServerArgs struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
}

type RemoveServerArgs struct {
	ID string `json:"id"`
}

// MembershipReply answers AddServer/RemoveServer once the config entry commits.
type MembershipReply struct {
	Status     string `json:"status"` // ok | not_leader | timeout | in_progress | ...
	LeaderHint string `json:"leaderHint,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

type ForceSnapshotReply struct {
	SnapshotIndex uint64 `json:"snapshotIndex"`
}
