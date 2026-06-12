// cluster.rs — child-process management and the RPC client side.
//
// The orchestrator is deliberately OUTSIDE the consensus: it talks to nodes
// only through the same public wire protocol any client would use. Killing a
// node is killing a real OS process; restarting it re-reads real files. The
// only "cheat" is SetBlockedPeers, the admin RPC that simulates partitions
// (root-less and deterministic, unlike iptables).
//
// Cross-language note on child cleanup: Go uses Pdeathsig (a Linux SysProcAttr)
// so the kernel SIGKILLs children if the orchestrator dies. That needs the
// syscall/libc layer, which this crate avoids (deps are serde/serde_json/rand
// only). Our belt-and-suspenders instead:
//   - a Drop impl on Cluster kills all children (covers panics + normal exit),
//   - kill_all() on REPL quit / scenario teardown,
//   - a best-effort SIGINT/SIGTERM handler installed in ctl.rs via a tiny
//     unsafe libc-free shim (see ctl.rs).
// If all of that is bypassed (kill -9 on ctl), `scripts/clean.sh` /
// `pkill -f 'node --id'` is the documented safety net.

use crate::messages::*;
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command as ProcCommand, Stdio};
use std::time::{Duration, Instant};

// NodeProc tracks one node child process (running or not).
pub struct NodeProc {
    pub id: String,
    pub addr: String,
    pub data_dir: PathBuf,
    pub peers_flag: String, // bootstrap --peers it was first started with
    pub child: Option<Child>, // None when not running
    pub log_path: PathBuf,    // node stderr goes here, not into the REPL
}

// Cluster owns the children and knows how to speak the protocol to them.
pub struct Cluster {
    pub node_bin: String,  // path to the node binary
    pub data_root: String, // data/<id>/ per node
    pub base_port: u16,    // node ports are base_port+1, base_port+2, ...
    pub trace_addr: String, // forwarded to children as --trace-addr ("" = off)
    pub nodes: BTreeMap<String, NodeProc>,
    pub order: Vec<String>, // stable display order
    pub client_seq: u64,    // our seq counter for exactly-once client requests
}

impl Cluster {
    pub fn new(node_bin: &str, data_root: &str, base_port: u16, trace_addr: &str) -> Cluster {
        Cluster {
            node_bin: node_bin.to_string(),
            data_root: data_root.to_string(),
            base_port,
            trace_addr: trace_addr.to_string(),
            nodes: BTreeMap::new(),
            order: Vec::new(),
            client_seq: 0,
        }
    }

    // ─────────────────────────── process lifecycle ───────────────────────────

    // spawn_initial wipes the data root and boots a fresh n-node cluster, every
    // node bootstrapped with the same --peers list (that IS the initial config).
    pub fn spawn_initial(&mut self, n: usize) -> Result<(), String> {
        let _ = std::fs::remove_dir_all(&self.data_root);
        let mut peers = String::new();
        for i in 1..=n {
            if i > 1 {
                peers.push(',');
            }
            peers.push_str(&format!("n{}=127.0.0.1:{}", i, self.base_port as usize + i));
        }
        for i in 1..=n {
            let id = format!("n{}", i);
            self.add_node_proc(&id, &peers)?;
            self.start_node(&id)?;
        }
        Ok(())
    }

    // add_node_proc registers a node slot (id → port base_port+<number in id>)
    // without starting it. peers_flag may be "" for join-only nodes that will
    // learn membership from the leader (the add-server flow).
    pub fn add_node_proc(&mut self, id: &str, peers_flag: &str) -> Result<(), String> {
        let num: usize = id
            .strip_prefix('n')
            .and_then(|s| s.parse().ok())
            .filter(|n| *n > 0)
            .ok_or_else(|| format!("node IDs look like n1, n2, ... (got {:?})", id))?;
        if self.nodes.contains_key(id) {
            return Ok(());
        }
        self.nodes.insert(
            id.to_string(),
            NodeProc {
                id: id.to_string(),
                addr: format!("127.0.0.1:{}", self.base_port as usize + num),
                data_dir: PathBuf::from(&self.data_root).join(id),
                peers_flag: peers_flag.to_string(),
                child: None,
                log_path: PathBuf::from(&self.data_root).join(format!("{}.log", id)),
            },
        );
        if !self.order.contains(&id.to_string()) {
            self.order.push(id.to_string());
            self.order.sort();
        }
        Ok(())
    }

    // start_node launches (or relaunches) the child process. Its stderr
    // narration is appended to data/<id>.log — `tail -f` one of those in another
    // terminal for a live per-node view.
    pub fn start_node(&mut self, id: &str) -> Result<(), String> {
        let np = self
            .nodes
            .get(id)
            .ok_or_else(|| format!("unknown node {}", id))?;
        if np.child.is_some() {
            return Err(format!("{} already running", id));
        }
        std::fs::create_dir_all(&np.data_dir).map_err(|e| e.to_string())?;
        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&np.log_path)
            .map_err(|e| e.to_string())?;
        let log_file2 = log_file.try_clone().map_err(|e| e.to_string())?;

        let mut args: Vec<String> = vec![
            "--id".into(),
            np.id.clone(),
            "--addr".into(),
            np.addr.clone(),
            "--data-dir".into(),
            np.data_dir.to_string_lossy().into_owned(),
        ];
        if !np.peers_flag.is_empty() {
            args.push("--peers".into());
            args.push(np.peers_flag.clone());
        }
        if !self.trace_addr.is_empty() {
            args.push("--trace-addr".into());
            args.push(self.trace_addr.clone());
        }

        let child = ProcCommand::new(&self.node_bin)
            .args(&args)
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(log_file2))
            .spawn()
            .map_err(|e| e.to_string())?;
        self.nodes.get_mut(id).unwrap().child = Some(child);
        Ok(())
    }

    // kill_node hard-kills the process — the orchestral equivalent of yanking
    // the power cord. Everything not fsync'd is gone; that's the point.
    pub fn kill_node(&mut self, id: &str) -> Result<(), String> {
        let np = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| format!("{} not running", id))?;
        match np.child.take() {
            Some(mut c) => {
                let _ = c.kill();
                let _ = c.wait();
                Ok(())
            }
            None => Err(format!("{} not running", id)),
        }
    }

    // running reports whether the child currently has a live process.
    pub fn running(&mut self, id: &str) -> bool {
        let np = match self.nodes.get_mut(id) {
            Some(np) => np,
            None => return false,
        };
        match &mut np.child {
            None => false,
            Some(c) => match c.try_wait() {
                Ok(Some(_)) => {
                    // process exited; reap and clear
                    np.child = None;
                    false
                }
                Ok(None) => true,
                Err(_) => true,
            },
        }
    }

    // kill_all tears the whole cluster down (REPL quit / scenario cleanup).
    pub fn kill_all(&mut self) {
        let ids = self.order.clone();
        for id in ids {
            if self.running(&id) {
                let _ = self.kill_node(&id);
            }
        }
    }

    // ids returns node IDs in stable display order.
    pub fn ids(&self) -> Vec<String> {
        self.order.clone()
    }

    // ─────────────────────────── the protocol client ───────────────────────────

    // status asks one node for its full status.
    pub fn status(&self, id: &str) -> Result<StatusReply, String> {
        let np = self.nodes.get(id).ok_or_else(|| format!("unknown node {}", id))?;
        rpc_typed::<serde_json::Value, StatusReply>(
            &np.addr,
            MSG_GET_STATUS,
            &serde_json::json!({}),
        )
    }

    // find_leader polls every reachable node and follows leader hints until one
    // node says "I am leader" — the client-side discovery loop every Raft client
    // implements somehow.
    pub fn find_leader(&self, timeout: Duration) -> Result<String, String> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            for id in &self.order {
                if let Ok(st) = self.status(id) {
                    if st.role == crate::raft::LEADER {
                        return Ok(id.clone());
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        Err(format!("no leader found within {:?}", timeout))
    }

    // client_request submits one KV op with our clientID/seq, retrying through
    // leader discovery until commit or timeout.
    pub fn client_request(
        &mut self,
        op: &str,
        key: &str,
        value: &str,
    ) -> Result<ClientReply, String> {
        self.client_seq += 1;
        let cmd = Command {
            op: op.to_string(),
            key: key.to_string(),
            value: value.to_string(),
            client_id: "ctl".to_string(),
            seq: self.client_seq,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            let leader = match self.find_leader(deadline.saturating_duration_since(Instant::now())) {
                Ok(l) => l,
                Err(_) => break,
            };
            let addr = self.nodes[&leader].addr.clone();
            match rpc_typed::<Command, ClientReply>(&addr, MSG_CLIENT_REQUEST, &cmd) {
                Err(_) => {
                    std::thread::sleep(Duration::from_millis(100));
                    continue; // node died mid-request? rediscover and retry (dedup saves us)
                }
                Ok(reply) => {
                    if reply.status == STATUS_OK {
                        return Ok(reply);
                    }
                    std::thread::sleep(Duration::from_millis(100)); // not_leader/timeout: rediscover
                }
            }
        }
        Err(format!("request {}({}) did not commit in time", op, key))
    }

    // partition installs symmetric firewall rules realizing the given groups:
    // every node blocks everyone outside its own group. Nodes not listed in any
    // group form an implicit final group of leftovers.
    pub fn partition(&mut self, groups: &[Vec<String>]) -> Result<(), String> {
        let mut side: BTreeMap<String, i32> = BTreeMap::new();
        for (gi, g) in groups.iter().enumerate() {
            for id in g {
                side.insert(id.clone(), gi as i32 + 1);
            }
        }
        for id in &self.order {
            side.entry(id.clone()).or_insert(0); // leftover group 0
        }
        let order = self.order.clone();
        let mut first_err: Option<String> = None;
        for id in &order {
            let mut blocked = Vec::new();
            for other in &order {
                if other != id && side.get(other) != side.get(id) {
                    blocked.push(other.clone());
                }
            }
            if !self.running(id) {
                continue;
            }
            let addr = self.nodes[id].addr.clone();
            let r = rpc_typed::<SetBlockedPeersArgs, serde_json::Value>(
                &addr,
                MSG_SET_BLOCKED_PEERS,
                &SetBlockedPeersArgs { peers: blocked },
            );
            if let Err(e) = r {
                if first_err.is_none() {
                    first_err = Some(format!("{}: {}", id, e));
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    // heal removes all firewall rules.
    pub fn heal(&mut self) -> Result<(), String> {
        let order = self.order.clone();
        let mut first_err: Option<String> = None;
        for id in &order {
            if !self.running(id) {
                continue;
            }
            let addr = self.nodes[id].addr.clone();
            let r = rpc_typed::<SetBlockedPeersArgs, serde_json::Value>(
                &addr,
                MSG_SET_BLOCKED_PEERS,
                &SetBlockedPeersArgs { peers: vec![] },
            );
            if let Err(e) = r {
                if first_err.is_none() {
                    first_err = Some(format!("{}: {}", id, e));
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    // add_server drives the full add-server flow: spawn the new node empty (it
    // idles — an empty config never campaigns), then ask the leader to admit it;
    // the leader replicates membership+data (snapshot if needed) to it.
    pub fn add_server(&mut self, id: &str) -> Result<MembershipReply, String> {
        self.add_node_proc(id, "")?; // "" = join-only bootstrap
        if !self.running(id) {
            self.start_node(id)?;
            std::thread::sleep(Duration::from_millis(300)); // let it bind its port
        }
        let addr = self.nodes[id].addr.clone();
        self.membership_change(
            MSG_ADD_SERVER,
            &serde_json::to_value(AddServerArgs {
                id: id.to_string(),
                addr,
            })
            .unwrap(),
        )
    }

    // remove_server asks the leader to evict a node, then kills the evictee:
    // a removed-but-running node would keep timing out and disturbing elections
    // with RequestVotes (the dissertation discusses this exact nuisance).
    pub fn remove_server(&mut self, id: &str) -> Result<MembershipReply, String> {
        let reply = self.membership_change(
            MSG_REMOVE_SERVER,
            &serde_json::to_value(RemoveServerArgs { id: id.to_string() }).unwrap(),
        )?;
        if reply.status == STATUS_OK && self.running(id) {
            std::thread::sleep(Duration::from_millis(500)); // let a self-removed leader finish stepping down
            let _ = self.kill_node(id);
        }
        Ok(reply)
    }

    // membership_change retries through leader discovery and the transient guard
    // rejections ("retry" while the no-op commits, "in_progress" while a previous
    // change lands).
    pub fn membership_change(
        &self,
        msg_type: &str,
        args: &serde_json::Value,
    ) -> Result<MembershipReply, String> {
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut last = MembershipReply::default();
        while Instant::now() < deadline {
            let leader = self.find_leader(deadline.saturating_duration_since(Instant::now()))?;
            let addr = self.nodes[&leader].addr.clone();
            match rpc_typed::<serde_json::Value, MembershipReply>(&addr, msg_type, args) {
                Err(_) => {
                    std::thread::sleep(Duration::from_millis(200));
                    continue;
                }
                Ok(r) => {
                    last = r;
                    match last.status.as_str() {
                        s if s == STATUS_OK || s == "rejected" => return Ok(last),
                        _ => std::thread::sleep(Duration::from_millis(200)), // not_leader/retry/in_progress/timeout → again
                    }
                }
            }
        }
        Err(format!("membership change did not complete: {:?}", last))
    }

    // force_snapshot triggers compaction on one node.
    pub fn force_snapshot(&self, id: &str) -> Result<u64, String> {
        let addr = self.nodes[id].addr.clone();
        let reply: ForceSnapshotReply =
            rpc_typed(&addr, MSG_FORCE_SNAPSHOT, &serde_json::json!({}))?;
        Ok(reply.snapshot_index)
    }
}

// Drop kills any children still running, so a panic anywhere in the orchestrator
// (or a forgotten kill_all) never leaves orphan node processes squatting ports.
impl Drop for Cluster {
    fn drop(&mut self) {
        for np in self.nodes.values_mut() {
            if let Some(mut c) = np.child.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
}

// rpc performs one NDJSON request/response exchange — the client mirror of
// transport.rs's server side, and exactly what the `nc` one-liner in
// docs/protocol.md does. Returns the raw Response.
pub fn rpc(addr: &str, msg_type: &str, args: &serde_json::Value) -> Result<Response, String> {
    let socket_addr = addr.parse().map_err(|e| format!("bad addr {}: {}", addr, e))?;
    let mut conn = TcpStream::connect_timeout(&socket_addr, Duration::from_secs(1))
        .map_err(|e| e.to_string())?;
    let env = Envelope {
        typ: msg_type.to_string(),
        from: "ctl".to_string(),
        body: args.clone(),
    };
    let b = serde_json::to_vec(&env).map_err(|e| e.to_string())?;
    let _ = conn.set_write_timeout(Some(Duration::from_secs(2)));
    let mut line = b;
    line.push(b'\n');
    conn.write_all(&line).map_err(|e| e.to_string())?;

    let _ = conn.set_read_timeout(Some(Duration::from_secs(12))); // client requests block until commit
    let mut resp_line = String::new();
    let mut reader = BufReader::new(conn);
    reader
        .read_line(&mut resp_line)
        .map_err(|e| e.to_string())?;
    let resp: Response = serde_json::from_str(&resp_line).map_err(|e| e.to_string())?;
    Ok(resp)
}

// rpc_typed wraps rpc with arg/reply (de)serialization and the ok=false check.
pub fn rpc_typed<A: serde::Serialize, R: serde::de::DeserializeOwned>(
    addr: &str,
    msg_type: &str,
    args: &A,
) -> Result<R, String> {
    let body = serde_json::to_value(args).map_err(|e| e.to_string())?;
    let resp = rpc(addr, msg_type, &body)?;
    if !resp.ok {
        return Err(format!("rpc {}: {}", msg_type, resp.error));
    }
    let body = resp.body.unwrap_or(serde_json::Value::Null);
    serde_json::from_value(body).map_err(|e| e.to_string())
}
