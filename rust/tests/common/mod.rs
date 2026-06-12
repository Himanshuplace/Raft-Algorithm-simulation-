// tests/common/mod.rs — the unit-test harness: a scriptable in-memory cluster.
//
// Twin of go/raft/testutil_test.go. Tests run on the FakeNetwork
// (transport_fake.rs) with shrunken timeouts, so a whole election takes ~200 ms
// instead of seconds and failure timing is scripted, not lucky. Persistence
// still uses real (temp) directories — the crash/restart tests genuinely
// re-read disk.
//
// Cross-language note: Go's *testing.T gives t.TempDir() and t.Fatalf. We roll
// our own: a unique temp dir under std::env::temp_dir() (no tempfile crate),
// cleaned up by TestCluster::Drop, and assertions that panic! (which the test
// harness reports as a failure) instead of t.Fatalf.

#![allow(dead_code)] // not every helper is used by every test file

use raftsim::raft::{Config, Options, Raft, LEADER};
use raftsim::server::Node;
use raftsim::transport_fake::FakeNetwork;
use raftsim::Command;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

// fast_options: same ratios as production (timeout ≈ 5× heartbeat), ~3× faster.
// snapshot_threshold is huge so snapshots never trigger unless a test forces it.
pub fn fast_options() -> Options {
    Options {
        election_timeout_min: Duration::from_millis(150),
        election_timeout_max: Duration::from_millis(300),
        heartbeat_interval: Duration::from_millis(30),
        tick_interval: Duration::from_millis(10),
        snapshot_threshold: 1 << 30,
    }
}

// unique_temp_dir builds a fresh, unique directory under the OS temp dir, the
// stand-in for Go's t.TempDir(). A global counter + the process id + a nanosecond
// clock makes collisions astronomically unlikely without any extra crate.
static COUNTER: AtomicU64 = AtomicU64::new(0);
pub fn unique_temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("raftsim-test-{}-{}-{}-{}", tag, pid, nanos, n));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub struct TestCluster {
    pub net: Arc<FakeNetwork>,
    pub ids: Vec<String>,
    pub rafts: BTreeMap<String, Arc<Raft>>,
    pub dirs: BTreeMap<String, PathBuf>,
    pub opts: Options,
    pub seq: u64,
    pub root: PathBuf, // unique temp root, removed on Drop
}

impl TestCluster {
    // new builds and starts an n-node cluster on a fake network.
    pub fn new(n: usize) -> TestCluster {
        let root = unique_temp_dir("cluster");
        let mut tc = TestCluster {
            net: FakeNetwork::new(),
            ids: Vec::new(),
            rafts: BTreeMap::new(),
            dirs: BTreeMap::new(),
            opts: fast_options(),
            seq: 0,
            root: root.clone(),
        };
        let mut peers: BTreeMap<String, String> = BTreeMap::new();
        for i in 1..=n {
            let id = format!("n{}", i);
            tc.ids.push(id.clone());
            peers.insert(id.clone(), format!("fake:{}", id)); // never dialed; FakeTransport routes by ID
            tc.dirs.insert(id.clone(), root.join(&id));
        }
        let ids = tc.ids.clone();
        for id in &ids {
            tc.start(id, &peers);
        }
        tc
    }

    // start boots (or re-boots) one node from its data dir.
    pub fn start(&mut self, id: &str, peers: &BTreeMap<String, String>) {
        let rf = Raft::new(Config {
            id: id.to_string(),
            addr: format!("fake:{}", id),
            peers: peers.clone(),
            data_dir: self.dirs[id].to_string_lossy().into_owned(),
            transport: self.net.transport_for(id),
            tracer: None,
            opts: self.opts.clone(),
            verbose: std::env::var("RAFT_TEST_VERBOSE").is_ok(),
        })
        .expect("start node");
        self.rafts.insert(id.to_string(), Arc::clone(&rf));
        self.net.register(id, Node::new(Arc::clone(&rf)));
        rf.start();
    }

    // crash kills a node AND unplugs it — like `kill -9` on a real process.
    pub fn crash(&mut self, id: &str) {
        self.rafts[id].kill();
        self.net.disconnect(id);
    }

    // restart re-boots a crashed node from its persisted state.
    pub fn restart(&mut self, id: &str, peers: &BTreeMap<String, String>) {
        self.net.reconnect(id);
        self.start(id, peers);
    }

    pub fn peers_map(&self) -> BTreeMap<String, String> {
        let mut m = BTreeMap::new();
        for id in &self.ids {
            m.insert(id.clone(), format!("fake:{}", id));
        }
        m
    }

    // wait_for_leader polls until exactly one live node is leader and returns its
    // ID. Poll-with-deadline (never bare sleeps) keeps tests fast AND unflaky.
    pub fn wait_for_leader(&self, timeout: Duration) -> String {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let mut leaders = Vec::new();
            for (id, rf) in &self.rafts {
                let st = rf.inner.lock().unwrap();
                if !st.dead && st.role == LEADER {
                    leaders.push(id.clone());
                }
            }
            if leaders.len() == 1 {
                return leaders[0].clone();
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("no single leader within {:?}", timeout);
    }

    // wait_for_leader_among polls until exactly one node WITHIN the subset leads
    // — needed during partitions, when a stranded ex-leader elsewhere still
    // wears the crown it cannot know it lost.
    pub fn wait_for_leader_among(&self, ids: &[String], timeout: Duration) -> String {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let ls = self.leaders_among(ids);
            if ls.len() == 1 {
                return ls[0].clone();
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("no single leader among {:?} within {:?}", ids, timeout);
    }

    // leaders_among counts current leaders within a subset (split-brain checks).
    pub fn leaders_among(&self, ids: &[String]) -> Vec<String> {
        let mut leaders = Vec::new();
        for id in ids {
            let rf = &self.rafts[id];
            let st = rf.inner.lock().unwrap();
            if !st.dead && st.role == LEADER {
                leaders.push(id.clone());
            }
        }
        leaders
    }

    // submit sends one put through whatever node currently leads, retrying until
    // success or deadline. This mirrors what a real client does.
    pub fn submit(&mut self, key: &str, value: &str) {
        let ids = self.ids.clone();
        self.submit_among(&ids, key, value);
    }

    // submit_among is submit restricted to a candidate subset — essential during
    // partitions, where a stranded ex-leader would swallow a request for its full
    // commit timeout before failing it.
    pub fn submit_among(&mut self, ids: &[String], key: &str, value: &str) {
        self.seq += 1;
        let cmd = Command {
            op: "put".to_string(),
            key: key.to_string(),
            value: value.to_string(),
            client_id: "test-client".to_string(),
            seq: self.seq,
        };
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            for id in ids {
                let rf = &self.rafts[id];
                let (dead, is_leader) = {
                    let st = rf.inner.lock().unwrap();
                    (st.dead, st.role == LEADER)
                };
                if dead || !is_leader {
                    continue;
                }
                if rf.submit(cmd.clone()).status == "ok" {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(30));
        }
        panic!("submit {}={} never succeeded", key, value);
    }

    // get reads a key through the leader (linearizable, via the log).
    pub fn get(&mut self, key: &str) -> (String, bool) {
        self.seq += 1;
        let cmd = Command {
            op: "get".to_string(),
            key: key.to_string(),
            value: String::new(),
            client_id: "test-client".to_string(),
            seq: self.seq,
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            for id in &self.ids {
                let rf = &self.rafts[id];
                let (dead, is_leader) = {
                    let st = rf.inner.lock().unwrap();
                    (st.dead, st.role == LEADER)
                };
                if dead || !is_leader {
                    continue;
                }
                let r = rf.submit(cmd.clone());
                if r.status == "ok" {
                    return (r.value, r.found);
                }
            }
            std::thread::sleep(Duration::from_millis(30));
        }
        panic!("get {} never succeeded", key);
    }

    // wait_applied blocks until every node in ids has applied through `index`.
    pub fn wait_applied(&self, ids: &[String], index: u64, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let mut done = true;
            for id in ids {
                let st = self.rafts[id].inner.lock().unwrap();
                if st.last_applied < index {
                    done = false;
                }
            }
            if done {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("nodes {:?} did not apply index {} within {:?}", ids, index, timeout);
    }

    // require_same_value asserts every listed node's KV agrees on key=want —
    // the State Machine Safety property made checkable.
    pub fn require_same_value(&self, ids: &[String], key: &str, want: &str) {
        for id in ids {
            let st = self.rafts[id].inner.lock().unwrap();
            let got = st.kv.data.get(key).cloned().unwrap_or_default();
            if got != want {
                panic!("{}: kv[{}] = {:?}, want {:?}", id, key, got, want);
            }
        }
    }

    pub fn term(&self, id: &str) -> u64 {
        self.rafts[id].inner.lock().unwrap().current_term
    }

    pub fn commit_index(&self, id: &str) -> u64 {
        self.rafts[id].inner.lock().unwrap().commit_index
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for rf in self.rafts.values() {
            rf.kill();
        }
        // Give threads a moment to observe `dead` and stop touching the dirs.
        std::thread::sleep(Duration::from_millis(20));
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
