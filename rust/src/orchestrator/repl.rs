// repl.rs — the interactive control room.
//
// Type `status` after each thing you do and watch the consequences ripple:
// kill the leader and see the term climb; partition the cluster and watch the
// minority stall; heal it and watch the divergent logs get repaired. Each
// node's full narration is in data/<id>.log (`tail -f` it live).

use crate::orchestrator::cluster::Cluster;
use crate::raft::LEADER;
use std::io::{self, BufRead, Write};
use std::time::{Duration, Instant};

const REPL_HELP: &str = r#"commands:
  status                      cluster table: role, term, commit, log, snapshot, blocks
  submit <key>=<value>        replicate a put through the leader
  get <key>                   linearizable read (goes through the log)
  del <key>                   delete a key
  kill <id>                   SIGKILL a node (power cord yank), e.g. kill n2
  restart <id>                restart a killed node from its disk state
  partition <g1> | <g2> ...   e.g. "partition n1,n2 | n3,n4,n5" (firewall both ways)
  heal                        remove all partitions
  add-server [id]             spawn a fresh node and admit it to the cluster
  remove-server <id>          evict a node from the cluster (then kill it)
  snapshot <id>               force log compaction on a node
  sleep <ms>                  pause (useful when pasting command sequences)
  help                        this text
  quit                        kill everything and exit"#;

// run_repl drives the loop until quit/EOF. Returns on user exit; the caller is
// responsible for kill_all (also wired to signals in ctl.rs).
pub fn run_repl(c: &mut Cluster) {
    println!(
        "raft REPL — `help` for commands. Node logs: {}/<id>.log",
        c.data_root
    );
    print_status(c);

    let stdin = io::stdin();
    loop {
        print!("raft> ");
        let _ = io::stdout().flush();
        let mut line = String::new();
        match stdin.lock().read_line(&mut line) {
            Ok(0) => return, // EOF (ctrl-D / piped input ended)
            Ok(_) => {}
            Err(_) => return,
        }
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }
        let fields: Vec<&str> = line.split_whitespace().collect();
        let cmd = fields[0];
        // rest = everything after the first token, trimmed (Go: TrimPrefix+TrimSpace).
        let rest = line[cmd.len()..].trim().to_string();

        match cmd {
            "help" => println!("{}", REPL_HELP),

            "status" => print_status(c),

            "submit" => {
                match rest.split_once('=') {
                    None => println!("usage: submit key=value"),
                    Some((k, v)) => {
                        let (k, v) = (k.trim().to_string(), v.trim().to_string());
                        let start = Instant::now();
                        match c.client_request("put", &k, &v) {
                            Err(e) => println!("error: {}", e),
                            Ok(_) => println!(
                                "committed {}={} in {:?}",
                                k,
                                v,
                                round_ms(start.elapsed())
                            ),
                        }
                    }
                }
            }

            "get" => match c.client_request("get", &rest, "") {
                Err(e) => println!("error: {}", e),
                Ok(reply) => {
                    if !reply.found {
                        println!("{} = (not set)", rest);
                    } else {
                        println!("{} = {}", rest, reply.value);
                    }
                }
            },

            "del" => match c.client_request("delete", &rest, "") {
                Err(e) => println!("error: {}", e),
                Ok(_) => println!("deleted {}", rest),
            },

            "kill" => match c.kill_node(&rest) {
                Err(e) => println!("error: {}", e),
                Ok(_) => println!("killed {} — watch the re-election with `status`", rest),
            },

            "restart" => match c.start_node(&rest) {
                Err(e) => println!("error: {}", e),
                Ok(_) => {
                    let dir = c.nodes[&rest].data_dir.to_string_lossy().into_owned();
                    println!("restarted {} from {}", rest, dir);
                }
            },

            "partition" => {
                let mut groups: Vec<Vec<String>> = Vec::new();
                for part in rest.split('|') {
                    let g: Vec<String> = part
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    if !g.is_empty() {
                        groups.push(g);
                    }
                }
                if groups.len() < 2 {
                    println!("usage: partition n1,n2 | n3,n4,n5");
                    continue;
                }
                if let Err(e) = c.partition(&groups) {
                    println!("warning: {}", e);
                }
                println!("partitioned. The side without a majority can no longer commit (or elect).");
            }

            "heal" => {
                if let Err(e) = c.heal() {
                    println!("warning: {}", e);
                }
                println!("healed. Watch divergent logs get repaired (`status`, node logs).");
            }

            "add-server" => {
                let mut id = rest.clone();
                if id.is_empty() {
                    // pick the next free n<K>
                    let mut k = 1;
                    loop {
                        let cand = format!("n{}", k);
                        if !c.nodes.contains_key(&cand) {
                            id = cand;
                            break;
                        }
                        k += 1;
                    }
                }
                println!("spawning {} and asking the leader to admit it...", id);
                match c.add_server(&id) {
                    Err(e) => println!("error: {}", e),
                    Ok(reply) => println!("add-server {}: {} {}", id, reply.status, reply.detail),
                }
            }

            "remove-server" => match c.remove_server(&rest) {
                Err(e) => println!("error: {}", e),
                Ok(reply) => println!("remove-server {}: {} {}", rest, reply.status, reply.detail),
            },

            "snapshot" => match c.force_snapshot(&rest) {
                Err(e) => println!("error: {}", e),
                Ok(idx) => println!("{} compacted through index {}", rest, idx),
            },

            "sleep" => {
                if let Ok(ms) = rest.parse::<u64>() {
                    std::thread::sleep(Duration::from_millis(ms));
                }
            }

            "quit" | "exit" => {
                c.kill_all();
                return;
            }

            other => println!("unknown command {:?} — `help` lists them", other),
        }
    }
}

// round_ms rounds a Duration to whole milliseconds (Go: Round(time.Millisecond)).
fn round_ms(d: Duration) -> Duration {
    Duration::from_millis(d.as_millis() as u64)
}

// print_status renders the cluster table — the REPL's main instrument.
pub fn print_status(c: &mut Cluster) {
    println!(
        "{:<4} {:<9} {:<5} {:<7} {:<7} {:<11} {:<9} {:<8} {}",
        "id", "role", "term", "commit", "applied", "log", "snapshot", "leader", "blocked"
    );
    let mut ids = c.ids();
    ids.sort();
    for id in ids {
        if !c.running(&id) {
            println!("{:<4} {:<9} (process down)", id, "DEAD");
            continue;
        }
        match c.status(&id) {
            Err(e) => println!("{:<4} {:<9} ({})", id, "??", e),
            Ok(st) => {
                let role = if st.role == LEADER {
                    "LEADER".to_string() // make the one that matters pop
                } else {
                    st.role.clone()
                };
                let logspan = format!("[{},{}]", st.log_first_index, st.log_last_index);
                let pad = 11usize.saturating_sub(logspan.len());
                println!(
                    "{:<4} {:<9} {:<5} {:<7} {:<7} {}{:pad$} @{:<8} {:<8} {}",
                    st.id,
                    role,
                    st.term,
                    st.commit_index,
                    st.last_applied,
                    logspan,
                    "",
                    st.snapshot_last_index,
                    st.leader_hint,
                    st.blocked_peers.join(","),
                    pad = pad,
                );
            }
        }
    }
}
