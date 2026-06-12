// transport_fake.go — an in-memory network for deterministic unit tests.
//
// Same Transport interface as the real TCP transport, but "the network" is a
// map and a mutex, and misbehavior is a method call: Disconnect a node, cut
// a link, Partition the cluster, add latency. Tests get to script the exact
// failure sequences that take hours to reproduce on real sockets.
//
// Fidelity detail worth copying: every message is round-tripped through
// json.Marshal/Unmarshal even though it never leaves the process. That (a)
// deep-copies everything, so no test can accidentally share memory across
// "the network", and (b) exercises the same struct tags the wire uses.
package raft

import (
	"encoding/json"
	"errors"
	"math/rand"
	"sync"
	"time"
)

// FakeNetwork is the shared medium; one per test cluster.
type FakeNetwork struct {
	mu           sync.Mutex
	nodes        map[string]*Node // who is plugged in
	disconnected map[string]bool  // node-level: crashed or isolated entirely
	cutLinks     map[string]bool  // directed link cuts, key "from→to"
	maxDelay     time.Duration    // uniform random per-message latency, 0 = none
}

func NewFakeNetwork() *FakeNetwork {
	return &FakeNetwork{
		nodes:        map[string]*Node{},
		disconnected: map[string]bool{},
		cutLinks:     map[string]bool{},
	}
}

// Register plugs a node into the network.
func (fn *FakeNetwork) Register(id string, n *Node) {
	fn.mu.Lock()
	defer fn.mu.Unlock()
	fn.nodes[id] = n
}

// Disconnect makes a node unreachable in BOTH directions — the standard way
// tests "crash" a node without killing its goroutines. (The node keeps
// running and timing out elections into the void, just like a partitioned
// real process would.)
func (fn *FakeNetwork) Disconnect(id string) {
	fn.mu.Lock()
	defer fn.mu.Unlock()
	fn.disconnected[id] = true
}

// Reconnect undoes Disconnect.
func (fn *FakeNetwork) Reconnect(id string) {
	fn.mu.Lock()
	defer fn.mu.Unlock()
	delete(fn.disconnected, id)
}

// CutLink severs one DIRECTION between two nodes (asymmetric failures are
// real and Raft must survive them).
func (fn *FakeNetwork) CutLink(from, to string) {
	fn.mu.Lock()
	defer fn.mu.Unlock()
	fn.cutLinks[from+"→"+to] = true
}

// Partition splits the cluster into groups: traffic flows within a group,
// never between groups. Heal() undoes it.
func (fn *FakeNetwork) Partition(groups ...[]string) {
	fn.mu.Lock()
	defer fn.mu.Unlock()
	fn.cutLinks = map[string]bool{}
	side := map[string]int{}
	for gi, g := range groups {
		for _, id := range g {
			side[id] = gi
		}
	}
	for a := range fn.nodes {
		for b := range fn.nodes {
			if a != b && side[a] != side[b] {
				fn.cutLinks[a+"→"+b] = true
			}
		}
	}
}

// Heal removes all link cuts (but not node-level Disconnects).
func (fn *FakeNetwork) Heal() {
	fn.mu.Lock()
	defer fn.mu.Unlock()
	fn.cutLinks = map[string]bool{}
}

// SetMaxDelay adds 0..d of random latency to every delivered message.
func (fn *FakeNetwork) SetMaxDelay(d time.Duration) {
	fn.mu.Lock()
	defer fn.mu.Unlock()
	fn.maxDelay = d
}

var errFakeUnreachable = errors.New("fake network: unreachable")

// FakeTransport is one node's plug into the FakeNetwork.
type FakeTransport struct {
	net  *FakeNetwork
	self string
}

func (fn *FakeNetwork) TransportFor(id string) *FakeTransport {
	return &FakeTransport{net: fn, self: id}
}

// Send mimics the real transport's semantics exactly: any blockage (either
// endpoint down, link cut, target missing) is an opaque error = silence.
// The receiver's own firewall (Node.Dispatch) still runs, so partition tests
// via SetBlockedPeers behave identically on fake and real networks.
func (ft *FakeTransport) Send(toID, addr string, env *Envelope) (*Response, error) {
	ft.net.mu.Lock()
	target := ft.net.nodes[toID]
	blocked := ft.net.disconnected[ft.self] || ft.net.disconnected[toID] ||
		ft.net.cutLinks[ft.self+"→"+toID] || target == nil
	delay := time.Duration(0)
	if ft.net.maxDelay > 0 {
		delay = time.Duration(rand.Int63n(int64(ft.net.maxDelay)))
	}
	ft.net.mu.Unlock()

	if blocked {
		return nil, errFakeUnreachable
	}
	if delay > 0 {
		time.Sleep(delay) // safe: Send is always called without rf.mu held
	}

	// JSON round-trip = deep copy + struct-tag exercise (see file header).
	b, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	var envCopy Envelope
	if err := json.Unmarshal(b, &envCopy); err != nil {
		return nil, err
	}

	resp := target.Dispatch(&envCopy)
	if resp == nil {
		return nil, errFakeUnreachable // receiver-side firewall drop
	}
	rb, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	var respCopy Response
	if err := json.Unmarshal(rb, &respCopy); err != nil {
		return nil, err
	}
	return &respCopy, nil
}
