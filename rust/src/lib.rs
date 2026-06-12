// lib.rs — the raftsim crate root: the module map.
//
// This is the Rust twin of the go/raft + go/orchestrator packages. The module
// decomposition mirrors the Go files one-for-one so a learner can read the two
// implementations side by side (see GUIDE.md for the reading order).
//
//   messages       ↔ go/raft/messages.go        (the wire types)
//   log            ↔ go/raft/log.go             (snapshot-offset arithmetic)
//   kv             ↔ go/raft/kv.go              (the replicated state machine)
//   trace          ↔ go/raft/trace.go           (the flight recorder)
//   raft           ↔ go/raft/raft.go            (core: state, roles, ticker, applier)
//   election       ↔ go/raft/election.go        (§5.2 elections + voting)
//   replication    ↔ go/raft/replication.go     (§5.3 log replication + commit rule)
//   persist        ↔ go/raft/persist.go         (durable term/vote/log)
//   snapshot       ↔ go/raft/snapshot.go        (§7 compaction + InstallSnapshot)
//   membership     ↔ go/raft/membership.go      (single-server config changes)
//   transport      ↔ go/raft/transport.go       (real NDJSON-over-TCP)
//   transport_fake ↔ go/raft/transport_fake.go  (in-memory test network)
//   server         ↔ go/raft/server.go          (Node dispatch + firewall)
//   orchestrator   ↔ go/orchestrator/*          (cluster mgmt, repl, scenarios)
//
// The algorithm's methods are split across modules via `impl Raft { ... }`
// blocks (Rust lets one type's methods live in several files), so each file
// maps to its Go sibling even though they all extend the same struct.

pub mod kv;
pub mod log;
pub mod messages;
pub mod trace;

pub mod raft;

pub mod election;
pub mod membership;
pub mod persist;
pub mod replication;
pub mod snapshot;

pub mod server;
pub mod transport;
pub mod transport_fake;

pub mod orchestrator;

// Convenience re-exports so call sites and tests can `use raftsim::Raft` etc.
pub use messages::*;
pub use raft::{default_options, Config, Options, Raft, CANDIDATE, FOLLOWER, LEADER};
pub use server::Node;
pub use transport::{TcpTransport, Transport};
pub use transport_fake::{FakeNetwork, FakeTransport};
pub use trace::Tracer;
