// messages.rs — every type that crosses the wire.
//
// This file is the Rust rendition of docs/protocol.md and the twin of
// go/raft/messages.go. The Go struct tags (`json:"..."`) and the serde renames
// here MUST stay in lockstep: that is the contract that lets you talk to a Go
// node and a Rust node with the same bytes.
//
// Cross-language note: Go uses `omitempty` on struct tags to drop zero-valued
// fields. serde's nearest equivalent is `#[serde(skip_serializing_if = ...)]`.
// We apply it exactly where Go does, so the emitted JSON is byte-identical.
//
// Reading order hint (see GUIDE.md): read this file first — Raft is mostly a
// careful conversation between nodes, and these are the sentences they can say.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

// We use BTreeMap (not HashMap) for the config maps so that serialized output
// has a deterministic key order — Go's encoding/json also sorts map keys, so
// this keeps the bytes identical and the wire dumps stable.
pub type ConfigMap = BTreeMap<String, String>;

// ---------------------------------------------------------------------------
// Log entries
// ---------------------------------------------------------------------------

// Entry types. Strings (not ints) on purpose: wire dumps stay human-readable.
pub const ENTRY_COMMAND: &str = "command"; // a client KV operation
pub const ENTRY_NOOP: &str = "noop"; // appended by a fresh leader to commit something in its own term (§5.4.2)
pub const ENTRY_CONFIG: &str = "config"; // a cluster-membership change (dissertation §4)

// LogEntry is one slot in the replicated log.
//
// `index` is stored INSIDE the entry even though it is derivable from the
// entry's position. After snapshotting truncates the log prefix, "position in
// the slice" and "Raft index" diverge by lastIncludedIndex; carrying the index
// in the entry makes that offset arithmetic checkable everywhere and makes
// wire/disk dumps self-describing.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: u64,
    pub term: u64,
    #[serde(rename = "type")]
    pub typ: String,
    // set when typ == ENTRY_COMMAND. Go: `command,omitempty` + pointer.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub command: Option<Command>,
    // set when typ == ENTRY_CONFIG: complete id→addr map. Go: `config,omitempty`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub config: Option<ConfigMap>,
}

// Command is a state-machine operation submitted by a client.
// clientId+seq implement exactly-once semantics: the KV machine remembers the
// highest seq applied per clientId and the reply it produced, so a retried
// command is answered from memory instead of being applied twice.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Command {
    pub op: String, // "put" | "get" | "delete"
    pub key: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub value: String,
    #[serde(rename = "clientId")]
    pub client_id: String,
    pub seq: u64,
}

// ---------------------------------------------------------------------------
// Envelope framing (docs/protocol.md §2–3)
// ---------------------------------------------------------------------------

// Envelope wraps every request: `type` selects the handler, `from` identifies
// the sender (used by the simulated firewall), `body` holds the RPC-specific
// args. Body stays as a raw JSON value so the transport can route without
// knowing every RPC's schema — only the handler decodes it.
//
// Cross-language note: Go uses json.RawMessage for Body. serde's equivalent is
// serde_json::Value (a parsed-but-untyped tree); we re-serialize/deserialize it
// in the handlers, exactly as Go does with RawMessage.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Envelope {
    #[serde(rename = "type")]
    pub typ: String,
    pub from: String,
    pub body: serde_json::Value,
}

// Response wraps every reply. ok=false means the RPC machinery itself failed
// (unknown type, bad JSON); application-level outcomes like "not_leader" are
// inside body because they are valid answers, not transport failures.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Response {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
}

// RPC type names — the values of Envelope.typ.
pub const MSG_REQUEST_VOTE: &str = "RequestVote";
pub const MSG_APPEND_ENTRIES: &str = "AppendEntries";
pub const MSG_INSTALL_SNAPSHOT: &str = "InstallSnapshot";
pub const MSG_CLIENT_REQUEST: &str = "ClientRequest";
pub const MSG_GET_STATUS: &str = "GetStatus";
pub const MSG_SET_BLOCKED_PEERS: &str = "SetBlockedPeers";
pub const MSG_ADD_SERVER: &str = "AddServer";
pub const MSG_REMOVE_SERVER: &str = "RemoveServer";
pub const MSG_FORCE_SNAPSHOT: &str = "ForceSnapshot";
pub const MSG_EXIT: &str = "Exit";

// ---------------------------------------------------------------------------
// RequestVote RPC (§5.2)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestVoteArgs {
    pub term: u64, // candidate's term
    #[serde(rename = "candidateId")]
    pub candidate_id: String, // candidate requesting vote
    #[serde(rename = "lastLogIndex")]
    pub last_log_index: u64, // index of candidate's last log entry (§5.4.1)
    #[serde(rename = "lastLogTerm")]
    pub last_log_term: u64, // term of candidate's last log entry
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestVoteReply {
    pub term: u64, // currentTerm, for candidate to update itself
    #[serde(rename = "voteGranted")]
    pub vote_granted: bool, // true means candidate received vote
}

// ---------------------------------------------------------------------------
// AppendEntries RPC (§5.3) — also the heartbeat (empty entries)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AppendEntriesArgs {
    pub term: u64, // leader's term
    #[serde(rename = "leaderId")]
    pub leader_id: String, // so followers can redirect clients
    #[serde(rename = "prevLogIndex")]
    pub prev_log_index: u64, // index of entry immediately preceding entries
    #[serde(rename = "prevLogTerm")]
    pub prev_log_term: u64, // term of that entry — the Log Matching check
    pub entries: Vec<LogEntry>, // empty for heartbeat
    #[serde(rename = "leaderCommit")]
    pub leader_commit: u64, // leader's commitIndex
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct AppendEntriesReply {
    pub term: u64,
    pub success: bool, // true if follower matched prevLogIndex/prevLogTerm

    // Fast-backoff hints (the optimisation sketched at the end of §5.3).
    // On mismatch the follower reports the term it has at prevLogIndex and the
    // first index of that term, letting the leader skip a whole term of
    // conflicting entries per round-trip instead of decrementing by one.
    #[serde(rename = "conflictIndex", default)]
    pub conflict_index: u64,
    #[serde(rename = "conflictTerm", default)]
    pub conflict_term: u64,
}

// ---------------------------------------------------------------------------
// InstallSnapshot RPC (§7)
// ---------------------------------------------------------------------------

// Sent when the follower is so far behind that the entries it needs were
// already compacted away. The whole snapshot travels in one message — our KV
// snapshots are tiny; the paper's offset/done chunking is discussed in GUIDE.md.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InstallSnapshotArgs {
    pub term: u64,
    #[serde(rename = "leaderId")]
    pub leader_id: String,
    #[serde(rename = "lastIncludedIndex")]
    pub last_included_index: u64, // snapshot replaces log up to and including this index
    #[serde(rename = "lastIncludedTerm")]
    pub last_included_term: u64,
    pub config: ConfigMap, // membership at the snapshot point
    pub machine: serde_json::Value, // opaque serialized state machine
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InstallSnapshotReply {
    pub term: u64,
}

// ---------------------------------------------------------------------------
// Client RPC (docs/protocol.md §5)
// ---------------------------------------------------------------------------

pub const STATUS_OK: &str = "ok";
pub const STATUS_NOT_LEADER: &str = "not_leader";
pub const STATUS_TIMEOUT: &str = "timeout";

// ClientRequestArgs is just a Command; Go uses a type alias, we do the same.
pub type ClientRequestArgs = Command;

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct ClientReply {
    pub status: String, // ok | not_leader | timeout
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub value: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub found: bool, // for get: did the key exist
    #[serde(rename = "leaderHint", default, skip_serializing_if = "String::is_empty")]
    pub leader_hint: String, // who we think is leader, for client retry
}

// Helper for serde's skip_serializing_if on a plain bool (Go's omitempty drops
// false). Free function because serde needs a path, not a closure.
fn is_false(b: &bool) -> bool {
    !*b
}

// ---------------------------------------------------------------------------
// Admin RPCs (docs/protocol.md §6)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StatusReply {
    pub id: String,
    pub addr: String,
    pub term: u64,
    pub role: String,
    #[serde(rename = "leaderHint")]
    pub leader_hint: String,
    #[serde(rename = "votedFor")]
    pub voted_for: String,
    #[serde(rename = "commitIndex")]
    pub commit_index: u64,
    #[serde(rename = "lastApplied")]
    pub last_applied: u64,
    #[serde(rename = "logFirstIndex")]
    pub log_first_index: u64,
    #[serde(rename = "logLastIndex")]
    pub log_last_index: u64,
    #[serde(rename = "snapshotLastIndex")]
    pub snapshot_last_index: u64,
    #[serde(rename = "snapshotLastTerm")]
    pub snapshot_last_term: u64,
    pub config: ConfigMap,
    #[serde(rename = "blockedPeers")]
    pub blocked_peers: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SetBlockedPeersArgs {
    pub peers: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SetBlockedPeersReply {
    pub blocked: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AddServerArgs {
    pub id: String,
    pub addr: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemoveServerArgs {
    pub id: String,
}

// MembershipReply answers AddServer/RemoveServer once the config entry commits.
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct MembershipReply {
    pub status: String, // ok | not_leader | timeout | in_progress | ...
    #[serde(rename = "leaderHint", default, skip_serializing_if = "String::is_empty")]
    pub leader_hint: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ForceSnapshotReply {
    #[serde(rename = "snapshotIndex")]
    pub snapshot_index: u64,
}
