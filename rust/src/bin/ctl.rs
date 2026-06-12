// ctl — the cluster orchestrator. Twin of go/cmd/raftctl/main.go.
//
//   ctl repl --nodes 3
//   ctl scenario leader-crash
//   ctl scenario all
//
// Add --trace-addr 127.0.0.1:22000 (and run the visualizer) to watch
// everything in the web UI while you drive.
//
// Default base port is 31000 (NOT 21000 like Go) so a Go cluster and a Rust
// cluster can run simultaneously without fighting over ports.

use raftsim::orchestrator::{run_repl, run_scenario, scenario_nodes, Cluster, SCENARIO_NAMES};
use std::path::PathBuf;

fn usage() -> ! {
    eprintln!(
        "usage:
  ctl repl     [--nodes N] [--base-port P] [--data-dir DIR] [--node-bin PATH] [--trace-addr H:P]
  ctl scenario <name|all> [same flags]

scenarios: {}",
        SCENARIO_NAMES.join(" ")
    );
    std::process::exit(2);
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        usage();
    }
    let mode = args[1].clone();

    // Hand-rolled flag parsing (no clap), mirroring the Go flag set.
    let mut nodes: usize = 3;
    let mut base_port: u16 = 31000; // NOT 21000 — see file header
    let mut data_dir = "./data".to_string();
    let mut node_bin = String::new();
    let mut trace_addr = String::new();

    // Positional scenario name (for `scenario <name>`) is args[2]; flags follow.
    let (scenario_name, flag_start) = match mode.as_str() {
        "repl" => (String::new(), 2),
        "scenario" => {
            if args.len() < 3 {
                eprintln!(
                    "usage: ctl scenario <name|all> [flags]\nscenarios: {:?}",
                    SCENARIO_NAMES
                );
                std::process::exit(2);
            }
            (args[2].clone(), 3)
        }
        _ => usage(),
    };

    let mut i = flag_start;
    while i < args.len() {
        let flag = args[i].as_str();
        let val = || args.get(i + 1).cloned().unwrap_or_default();
        match flag {
            "--nodes" => {
                nodes = val().parse().unwrap_or(3);
                i += 2;
            }
            "--base-port" => {
                base_port = val().parse().unwrap_or(31000);
                i += 2;
            }
            "--data-dir" => {
                data_dir = val();
                i += 2;
            }
            "--node-bin" => {
                node_bin = val();
                i += 2;
            }
            "--trace-addr" => {
                trace_addr = val();
                i += 2;
            }
            other => {
                eprintln!("ctl: unknown flag {:?}", other);
                i += 1;
            }
        }
    }

    let bin = match locate_node_binary(&node_bin) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("error: {}", e);
            std::process::exit(1);
        }
    };

    // new_cluster spawns n fresh nodes. Whatever happens — ctrl-C, panic, normal
    // exit — Cluster's Drop impl + the explicit kill_all calls ensure no orphan
    // children. (Cross-language note: Go also wires SIGINT via os/signal +
    // Pdeathsig; we keep deps minimal and rely on Drop + kill_all. `kill -9` on
    // ctl itself is the one case Drop can't cover — `scripts/clean.sh` /
    // `pkill -f 'node --id'` is the documented safety net.)
    let new_cluster = |n: usize| -> Cluster {
        let mut c = Cluster::new(&bin, &data_dir, base_port, &trace_addr);
        if let Err(e) = c.spawn_initial(n) {
            eprintln!("spawn cluster: {}", e);
            c.kill_all();
            std::process::exit(1);
        }
        c
    };

    match mode.as_str() {
        "repl" => {
            let mut c = new_cluster(nodes);
            run_repl(&mut c);
            c.kill_all();
        }
        "scenario" => {
            let names: Vec<String> = if scenario_name == "all" {
                SCENARIO_NAMES.iter().map(|s| s.to_string()).collect()
            } else {
                vec![scenario_name]
            };
            for name in names {
                println!("\n══════════ SCENARIO: {} ══════════", name);
                // Each scenario dictates its own cluster size — its partition
                // arithmetic depends on it.
                let mut c = new_cluster(scenario_nodes(&name));
                let result = run_scenario(&mut c, &name);
                c.kill_all();
                match result {
                    Err(e) => {
                        eprintln!("\nSCENARIO {} FAILED: {}", name, e);
                        std::process::exit(1);
                    }
                    Ok(()) => {
                        println!("\n══════════ SCENARIO {} PASSED ══════════", name);
                    }
                }
            }
        }
        _ => usage(),
    }
}

// locate_node_binary finds the `node` binary: explicit flag → next to our own
// executable (current_exe) → error. (Go also falls back to `go build`; the Rust
// equivalent would be `cargo build`, which we skip — cargo already built `node`
// alongside `ctl`, so the current_exe sibling lookup always works.)
fn locate_node_binary(flag_value: &str) -> Result<String, String> {
    if !flag_value.is_empty() {
        return Ok(flag_value.to_string());
    }
    if let Ok(self_exe) = std::env::current_exe() {
        if let Some(dir) = self_exe.parent() {
            let cand: PathBuf = dir.join("node");
            if cand.exists() {
                return Ok(cand.to_string_lossy().into_owned());
            }
            // On some platforms binaries carry an extension; try `node.exe`.
            let cand_exe: PathBuf = dir.join("node.exe");
            if cand_exe.exists() {
                return Ok(cand_exe.to_string_lossy().into_owned());
            }
        }
    }
    Err("`node` binary not found next to ctl (build with `cargo build`, or pass --node-bin)".to_string())
}
