// testutil_test.go — the unit-test harness: a scriptable in-memory cluster.
//
// Tests run on the FakeNetwork (transport_fake.go) with shrunken timeouts,
// so a whole election takes ~200 ms instead of seconds and failure timing is
// scripted, not lucky. Persistence still uses real (temp) directories — the
// crash/restart tests genuinely re-read disk.
package raft

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// fastOptions: same ratios as production (timeout ≈ 5× heartbeat), ~3× faster.
// SnapshotThreshold is huge so snapshots never trigger unless a test forces it.
func fastOptions() Options {
	return Options{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  30 * time.Millisecond,
		TickInterval:       10 * time.Millisecond,
		SnapshotThreshold:  1 << 30,
	}
}

type testCluster struct {
	t     *testing.T
	net   *FakeNetwork
	ids   []string
	rafts map[string]*Raft
	dirs  map[string]string
	opts  Options
	seq   uint64 // client sequence counter for submits
}

// newTestCluster builds and starts an n-node cluster on a fake network.
func newTestCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	tc := &testCluster{
		t:     t,
		net:   NewFakeNetwork(),
		rafts: map[string]*Raft{},
		dirs:  map[string]string{},
		opts:  fastOptions(),
	}
	peers := map[string]string{}
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		tc.ids = append(tc.ids, id)
		peers[id] = "fake:" + id // never dialed; FakeTransport routes by ID
		tc.dirs[id] = filepath.Join(t.TempDir(), id)
	}
	for _, id := range tc.ids {
		tc.start(id, peers)
	}
	t.Cleanup(tc.shutdown)
	return tc
}

// start boots (or re-boots) one node from its data dir.
func (tc *testCluster) start(id string, peers map[string]string) {
	tc.t.Helper()
	quiet := log.New(io.Discard, "", 0)
	if os.Getenv("RAFT_TEST_VERBOSE") != "" {
		quiet = log.New(os.Stderr, "", log.Ltime|log.Lmicroseconds)
	}
	rf, err := NewRaft(Config{
		ID:        id,
		Addr:      "fake:" + id,
		Peers:     peers,
		DataDir:   tc.dirs[id],
		Transport: tc.net.TransportFor(id),
		Logger:    quiet,
		Opts:      tc.opts,
	})
	if err != nil {
		tc.t.Fatalf("start %s: %v", id, err)
	}
	tc.rafts[id] = rf
	tc.net.Register(id, NewNode(rf))
	rf.Start()
}

// crash kills a node AND unplugs it — like `kill -9` on a real process.
func (tc *testCluster) crash(id string) {
	tc.t.Helper()
	tc.rafts[id].Kill()
	tc.net.Disconnect(id)
}

// restart re-boots a crashed node from its persisted state.
func (tc *testCluster) restart(id string, peers map[string]string) {
	tc.t.Helper()
	tc.net.Reconnect(id)
	tc.start(id, peers)
}

func (tc *testCluster) shutdown() {
	for _, rf := range tc.rafts {
		rf.Kill()
	}
}

func (tc *testCluster) peersMap() map[string]string {
	m := map[string]string{}
	for _, id := range tc.ids {
		m[id] = "fake:" + id
	}
	return m
}

// waitForLeader polls until exactly one live node is leader and returns its
// ID. Poll-with-deadline (never bare sleeps) keeps tests fast AND unflaky.
func (tc *testCluster) waitForLeader(timeout time.Duration) string {
	tc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaders := []string{}
		for id, rf := range tc.rafts {
			rf.mu.Lock()
			if !rf.dead && rf.role == Leader {
				leaders = append(leaders, id)
			}
			rf.mu.Unlock()
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	tc.t.Fatalf("no single leader within %v", timeout)
	return ""
}

// waitForLeaderAmong polls until exactly one node WITHIN the subset leads —
// needed during partitions, when a stranded ex-leader elsewhere still wears
// the crown it cannot know it lost.
func (tc *testCluster) waitForLeaderAmong(ids []string, timeout time.Duration) string {
	tc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ls := tc.leadersAmong(ids); len(ls) == 1 {
			return ls[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	tc.t.Fatalf("no single leader among %v within %v", ids, timeout)
	return ""
}

// leadersAmong counts current leaders within a subset (split-brain checks).
func (tc *testCluster) leadersAmong(ids []string) []string {
	leaders := []string{}
	for _, id := range ids {
		rf := tc.rafts[id]
		rf.mu.Lock()
		if !rf.dead && rf.role == Leader {
			leaders = append(leaders, id)
		}
		rf.mu.Unlock()
	}
	return leaders
}

// submit sends one put through whatever node currently leads, retrying until
// success or deadline. This mirrors what a real client does.
func (tc *testCluster) submit(key, value string) {
	tc.submitAmong(tc.ids, key, value)
}

// submitAmong is submit restricted to a candidate subset — essential during
// partitions, where a stranded ex-leader would swallow a request for its full
// commit timeout before failing it.
func (tc *testCluster) submitAmong(ids []string, key, value string) {
	tc.t.Helper()
	tc.seq++
	cmd := Command{Op: "put", Key: key, Value: value, ClientID: "test-client", Seq: tc.seq}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range ids {
			rf := tc.rafts[id]
			rf.mu.Lock()
			dead, isLeader := rf.dead, rf.role == Leader
			rf.mu.Unlock()
			if dead || !isLeader {
				continue
			}
			if r := rf.Submit(cmd); r.Status == StatusOK {
				return
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	tc.t.Fatalf("submit %s=%s never succeeded", key, value)
}

// get reads a key through the leader (linearizable, via the log).
func (tc *testCluster) get(key string) (string, bool) {
	tc.t.Helper()
	tc.seq++
	cmd := Command{Op: "get", Key: key, ClientID: "test-client", Seq: tc.seq}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range tc.ids {
			rf := tc.rafts[id]
			rf.mu.Lock()
			dead, isLeader := rf.dead, rf.role == Leader
			rf.mu.Unlock()
			if dead || !isLeader {
				continue
			}
			if r := rf.Submit(cmd); r.Status == StatusOK {
				return r.Value, r.Found
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	tc.t.Fatalf("get %s never succeeded", key)
	return "", false
}

// waitApplied blocks until every node in ids has applied through `index`.
func (tc *testCluster) waitApplied(ids []string, index uint64, timeout time.Duration) {
	tc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		done := true
		for _, id := range ids {
			rf := tc.rafts[id]
			rf.mu.Lock()
			if rf.lastApplied < index {
				done = false
			}
			rf.mu.Unlock()
		}
		if done {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	tc.t.Fatalf("nodes %v did not apply index %d within %v", ids, index, timeout)
}

// requireSameValue asserts every listed node's KV agrees on key=want —
// the State Machine Safety property made checkable.
func (tc *testCluster) requireSameValue(ids []string, key, want string) {
	tc.t.Helper()
	for _, id := range ids {
		rf := tc.rafts[id]
		rf.mu.Lock()
		got := rf.kv.Data[key]
		rf.mu.Unlock()
		if got != want {
			tc.t.Fatalf("%s: kv[%s] = %q, want %q", id, key, got, want)
		}
	}
}

func (tc *testCluster) term(id string) uint64 {
	rf := tc.rafts[id]
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm
}

func (tc *testCluster) commitIndex(id string) uint64 {
	rf := tc.rafts[id]
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.commitIndex
}
