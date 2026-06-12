// transport_fake.rs — an in-memory network for deterministic unit tests.
//
// Same Transport trait as the real TCP transport, but "the network" is a map
// and a mutex, and misbehavior is a method call: disconnect a node, cut a
// link, partition the cluster, add latency. Tests get to script the exact
// failure sequences that take hours to reproduce on real sockets.
//
// Fidelity detail worth copying: every message is round-tripped through
// serde_json even though it never leaves the process. That (a) deep-copies
// everything, so no test can accidentally share memory across "the network",
// and (b) exercises the same renames the wire uses.

use crate::messages::{Envelope, Response};
use crate::server::Node;
use crate::transport::Transport;
use rand::Rng;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Inner is the shared medium's mutable state, behind one Mutex.
struct Inner {
    nodes: BTreeMap<String, Arc<Node>>, // who is plugged in
    disconnected: BTreeSet<String>,     // node-level: crashed or isolated entirely
    cut_links: BTreeSet<String>,        // directed link cuts, key "from→to"
    max_delay: Duration,                // uniform random per-message latency, 0 = none
}

// FakeNetwork is the shared medium; one per test cluster.
pub struct FakeNetwork {
    inner: Mutex<Inner>,
}

impl FakeNetwork {
    pub fn new() -> Arc<FakeNetwork> {
        Arc::new(FakeNetwork {
            inner: Mutex::new(Inner {
                nodes: BTreeMap::new(),
                disconnected: BTreeSet::new(),
                cut_links: BTreeSet::new(),
                max_delay: Duration::from_millis(0),
            }),
        })
    }

    // register plugs a node into the network.
    pub fn register(&self, id: &str, n: Arc<Node>) {
        self.inner.lock().unwrap().nodes.insert(id.to_string(), n);
    }

    // disconnect makes a node unreachable in BOTH directions — the standard way
    // tests "crash" a node without killing its threads. (The node keeps running
    // and timing out elections into the void, just like a partitioned real
    // process would.)
    pub fn disconnect(&self, id: &str) {
        self.inner.lock().unwrap().disconnected.insert(id.to_string());
    }

    // reconnect undoes disconnect.
    pub fn reconnect(&self, id: &str) {
        self.inner.lock().unwrap().disconnected.remove(id);
    }

    // cut_link severs one DIRECTION between two nodes (asymmetric failures are
    // real and Raft must survive them).
    pub fn cut_link(&self, from: &str, to: &str) {
        self.inner
            .lock()
            .unwrap()
            .cut_links
            .insert(format!("{}→{}", from, to));
    }

    // partition splits the cluster into groups: traffic flows within a group,
    // never between groups. heal() undoes it.
    pub fn partition(&self, groups: &[Vec<String>]) {
        let mut inner = self.inner.lock().unwrap();
        inner.cut_links = BTreeSet::new();
        let mut side: BTreeMap<String, usize> = BTreeMap::new();
        for (gi, g) in groups.iter().enumerate() {
            for id in g {
                side.insert(id.clone(), gi);
            }
        }
        let ids: Vec<String> = inner.nodes.keys().cloned().collect();
        for a in &ids {
            for b in &ids {
                if a != b && side.get(a) != side.get(b) {
                    inner.cut_links.insert(format!("{}→{}", a, b));
                }
            }
        }
    }

    // heal removes all link cuts (but not node-level disconnects).
    pub fn heal(&self) {
        self.inner.lock().unwrap().cut_links = BTreeSet::new();
    }

    // set_max_delay adds 0..d of random latency to every delivered message.
    pub fn set_max_delay(&self, d: Duration) {
        self.inner.lock().unwrap().max_delay = d;
    }

    // transport_for returns one node's plug into the network.
    pub fn transport_for(self: &Arc<Self>, id: &str) -> Arc<FakeTransport> {
        Arc::new(FakeTransport {
            net: Arc::clone(self),
            self_id: id.to_string(),
        })
    }
}

// FakeTransport is one node's plug into the FakeNetwork.
pub struct FakeTransport {
    net: Arc<FakeNetwork>,
    self_id: String,
}

impl Transport for FakeTransport {
    // send mimics the real transport's semantics exactly: any blockage (either
    // endpoint down, link cut, target missing) is an opaque error = silence.
    // The receiver's own firewall (Node::dispatch) still runs, so partition
    // tests via SetBlockedPeers behave identically on fake and real networks.
    fn send(&self, to_id: &str, _addr: &str, env: &Envelope) -> Result<Response, String> {
        let (target, blocked, delay) = {
            let inner = self.net.inner.lock().unwrap();
            let target = inner.nodes.get(to_id).cloned();
            let blocked = inner.disconnected.contains(&self.self_id)
                || inner.disconnected.contains(to_id)
                || inner.cut_links.contains(&format!("{}→{}", self.self_id, to_id))
                || target.is_none();
            let delay = if inner.max_delay > Duration::from_millis(0) {
                Duration::from_nanos(rand::thread_rng().gen_range(0..inner.max_delay.as_nanos() as u64))
            } else {
                Duration::from_millis(0)
            };
            (target, blocked, delay)
        };

        if blocked {
            return Err("fake network: unreachable".to_string());
        }
        if delay > Duration::from_millis(0) {
            std::thread::sleep(delay); // safe: send is always called without the state lock held
        }

        // JSON round-trip = deep copy + rename exercise (see file header).
        let b = serde_json::to_vec(env).map_err(|e| e.to_string())?;
        let env_copy: Envelope = serde_json::from_slice(&b).map_err(|e| e.to_string())?;

        let target = target.unwrap();
        match target.dispatch(&env_copy) {
            None => Err("fake network: unreachable".to_string()), // receiver-side firewall drop
            Some(resp) => {
                let rb = serde_json::to_vec(&resp).map_err(|e| e.to_string())?;
                let resp_copy: Response = serde_json::from_slice(&rb).map_err(|e| e.to_string())?;
                Ok(resp_copy)
            }
        }
    }
}
