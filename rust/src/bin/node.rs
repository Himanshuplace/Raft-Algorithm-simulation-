// node — one Raft server as one OS process. Twin of go/cmd/raft-node/main.go.
//
// The orchestrator (ctl) normally spawns these, but running them by hand in
// three terminals is a great way to SEE the algorithm:
//
//   cargo run --bin node -- --id n1 --addr 127.0.0.1:31001 \
//       --peers n1=127.0.0.1:31001,n2=127.0.0.1:31002,n3=127.0.0.1:31003 \
//       --data-dir ./data/n1
//
// ...and the same for n2/n3. Watch the stderr narration: timeouts, votes, a
// leader emerging. Then talk to one with netcat (or bash /dev/tcp):
//
//   echo '{"type":"GetStatus","from":"you","body":{}}' | nc 127.0.0.1 31001

use raftsim::raft::{default_options, Config, Raft};
use raftsim::server::Node;
use raftsim::transport::TcpTransport;
use raftsim::trace::Tracer;
use std::collections::BTreeMap;
use std::sync::Arc;

fn main() {
    // Hand-rolled arg parsing (no clap) — same flags as the Go binary.
    let mut id = String::new();
    let mut addr = String::new();
    let mut peers_flag = String::new();
    let mut data_dir = String::new();
    let mut trace_addr = String::new();

    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        let flag = args[i].as_str();
        let val = || args.get(i + 1).cloned().unwrap_or_default();
        match flag {
            "--id" => {
                id = val();
                i += 2;
            }
            "--addr" => {
                addr = val();
                i += 2;
            }
            "--peers" => {
                peers_flag = val();
                i += 2;
            }
            "--data-dir" => {
                data_dir = val();
                i += 2;
            }
            "--trace-addr" => {
                trace_addr = val();
                i += 2;
            }
            other => {
                eprintln!("node: unknown flag {:?}", other);
                i += 1;
            }
        }
    }

    if id.is_empty() || addr.is_empty() || data_dir.is_empty() {
        eprintln!("usage: node --id n1 --addr host:port --data-dir DIR [--peers id=addr,...] [--trace-addr host:port]");
        std::process::exit(2);
    }

    // Parse "n1=127.0.0.1:31001,n2=..." into the bootstrap config map.
    let mut peers: BTreeMap<String, String> = BTreeMap::new();
    if !peers_flag.is_empty() {
        for pair in peers_flag.split(',') {
            match pair.split_once('=') {
                Some((k, v)) => {
                    peers.insert(k.to_string(), v.to_string());
                }
                None => {
                    eprintln!("bad --peers entry {:?} (want id=addr)", pair);
                    std::process::exit(1);
                }
            }
        }
    }

    // Order of bring-up:
    //   1. bind the port (fail fast on collisions, before touching disk)
    //   2. restore Raft state from disk
    //   3. install the dispatch bridge transport→node
    //   4. start accepting and start the Raft threads
    let transport = match TcpTransport::new(&addr) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("listen {}: {}", addr, e);
            std::process::exit(1);
        }
    };

    let rf = match Raft::new(Config {
        id: id.clone(),
        addr: addr.clone(),
        peers,
        data_dir,
        transport: transport.clone(), // Arc<TcpTransport> coerces to Arc<dyn Transport>
        tracer: Tracer::new(&trace_addr),
        opts: default_options(),
        verbose: true,
    }) {
        Ok(rf) => rf,
        Err(e) => {
            eprintln!("restore state: {}", e);
            std::process::exit(1);
        }
    };

    let node: Arc<Node> = Node::new(Arc::clone(&rf));
    // Install the dispatch bridge: every inbound envelope flows to node.dispatch.
    let node_for_dispatch = Arc::clone(&node);
    transport.set_dispatch(Box::new(move |env| node_for_dispatch.dispatch(env)));

    rf.start();
    eprintln!("[{}] listening on {} (peers: {})", id, addr, peers_flag);
    transport.serve(); // blocks until the listener closes (i.e. forever / kill)
}
