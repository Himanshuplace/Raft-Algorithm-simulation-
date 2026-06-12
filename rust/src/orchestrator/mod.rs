// orchestrator/mod.rs — the cluster orchestrator package root.
//
// Mirrors go/orchestrator: child-process management + the protocol client
// (cluster.rs), the interactive control room (repl.rs), and the six scripted
// failure stories (scenarios.rs). The orchestrator lives OUTSIDE the consensus:
// it talks to nodes only through the same public wire protocol any client
// would use.

pub mod cluster;
pub mod repl;
pub mod scenarios;

pub use cluster::{rpc, Cluster};
pub use repl::run_repl;
pub use scenarios::{run_scenario, scenario_nodes, SCENARIO_NAMES};
