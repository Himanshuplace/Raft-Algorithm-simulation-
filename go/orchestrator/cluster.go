// cluster.go — child-process management and the RPC client side.
//
// The orchestrator is deliberately OUTSIDE the consensus: it talks to nodes
// only through the same public wire protocol any client would use. Killing a
// node is killing a real OS process; restarting it re-reads real files. The
// only "cheat" is SetBlockedPeers, the admin RPC that simulates partitions
// (root-less and deterministic, unlike iptables).
package orchestrator

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"raftsim/raft"
)

// NodeProc tracks one raft-node child process (running or not).
type NodeProc struct {
	ID        string
	Addr      string
	DataDir   string
	PeersFlag string    // bootstrap --peers it was first started with
	Cmd       *exec.Cmd // nil when not running
	LogPath   string    // node stderr goes here, not into the REPL
}

// Cluster owns the children and knows how to speak the protocol to them.
type Cluster struct {
	NodeBin   string // path to the raft-node binary
	DataRoot  string // data/<id>/ per node
	BasePort  int    // node ports are BasePort+1, BasePort+2, ...
	TraceAddr string // forwarded to children as --trace-addr ("" = off)
	Nodes     map[string]*NodeProc
	order     []string // stable display order
	clientSeq uint64   // our seq counter for exactly-once client requests
}

func NewCluster(nodeBin, dataRoot string, basePort int, traceAddr string) *Cluster {
	return &Cluster{
		NodeBin:   nodeBin,
		DataRoot:  dataRoot,
		BasePort:  basePort,
		TraceAddr: traceAddr,
		Nodes:     map[string]*NodeProc{},
	}
}

// ─────────────────────────── process lifecycle ───────────────────────────

// SpawnInitial wipes the data root and boots a fresh n-node cluster, every
// node bootstrapped with the same --peers list (that IS the initial config).
func (c *Cluster) SpawnInitial(n int) error {
	os.RemoveAll(c.DataRoot)
	peers := ""
	for i := 1; i <= n; i++ {
		if i > 1 {
			peers += ","
		}
		peers += fmt.Sprintf("n%d=127.0.0.1:%d", i, c.BasePort+i)
	}
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		if err := c.AddNodeProc(id, peers); err != nil {
			return err
		}
		if err := c.StartNode(id); err != nil {
			return err
		}
	}
	return nil
}

// AddNodeProc registers a node slot (id → port BasePort+<number in id>)
// without starting it. peersFlag may be "" for join-only nodes that will
// learn membership from the leader (the add-server flow).
func (c *Cluster) AddNodeProc(id, peersFlag string) error {
	num := 0
	if _, err := fmt.Sscanf(id, "n%d", &num); err != nil || num <= 0 {
		return fmt.Errorf("node IDs look like n1, n2, ... (got %q)", id)
	}
	if _, exists := c.Nodes[id]; exists {
		return nil
	}
	c.Nodes[id] = &NodeProc{
		ID:        id,
		Addr:      fmt.Sprintf("127.0.0.1:%d", c.BasePort+num),
		DataDir:   filepath.Join(c.DataRoot, id),
		PeersFlag: peersFlag,
		LogPath:   filepath.Join(c.DataRoot, id+".log"),
	}
	c.order = append(c.order, id)
	sort.Strings(c.order)
	return nil
}

// StartNode launches (or relaunches) the child process. Its stderr narration
// is appended to data/<id>.log — `tail -f` one of those in another terminal
// for a live per-node view.
func (c *Cluster) StartNode(id string) error {
	np, ok := c.Nodes[id]
	if !ok {
		return fmt.Errorf("unknown node %s", id)
	}
	if np.Cmd != nil {
		return fmt.Errorf("%s already running", id)
	}
	if err := os.MkdirAll(np.DataDir, 0o755); err != nil {
		return err
	}
	logFile, err := os.OpenFile(np.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}

	args := []string{"--id", np.ID, "--addr", np.Addr, "--data-dir", np.DataDir}
	if np.PeersFlag != "" {
		args = append(args, "--peers", np.PeersFlag)
	}
	if c.TraceAddr != "" {
		args = append(args, "--trace-addr", c.TraceAddr)
	}

	cmd := exec.Command(c.NodeBin, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	// Pdeathsig: if the orchestrator dies (even kill -9), the kernel SIGKILLs
	// the children — no zombie raft-nodes squatting on the ports.
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		logFile.Close()
		return err
	}
	np.Cmd = cmd
	go func() { // reap on exit so kills don't leave zombies
		cmd.Wait()
		logFile.Close()
	}()
	return nil
}

// KillNode hard-kills the process — the orchestral equivalent of yanking the
// power cord. Everything not fsync'd is gone; that's the point.
func (c *Cluster) KillNode(id string) error {
	np, ok := c.Nodes[id]
	if !ok || np.Cmd == nil {
		return fmt.Errorf("%s not running", id)
	}
	np.Cmd.Process.Kill()
	np.Cmd.Wait()
	np.Cmd = nil
	return nil
}

// Running reports whether the child currently has a live process.
func (c *Cluster) Running(id string) bool {
	np, ok := c.Nodes[id]
	if !ok || np.Cmd == nil {
		return false
	}
	// ProcessState is set once Wait() (in the reaper goroutine) completes.
	if np.Cmd.ProcessState != nil {
		np.Cmd = nil
		return false
	}
	return true
}

// KillAll tears the whole cluster down (REPL quit / scenario cleanup).
func (c *Cluster) KillAll() {
	for _, id := range c.order {
		if c.Running(id) {
			c.KillNode(id)
		}
	}
}

// IDs returns node IDs in stable display order.
func (c *Cluster) IDs() []string { return append([]string{}, c.order...) }

// ─────────────────────────── the protocol client ───────────────────────────

// RPC performs one NDJSON request/response exchange — the client mirror of
// transport.go's server side, and exactly what the `nc` one-liner in
// docs/protocol.md does.
func RPC(addr, msgType string, args any, reply any) error {
	conn, err := net.DialTimeout("tcp", addr, 1*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()

	body, err := json.Marshal(args)
	if err != nil {
		return err
	}
	env := raft.Envelope{Type: msgType, From: "ctl", Body: body}
	b, _ := json.Marshal(&env)
	conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return err
	}

	conn.SetReadDeadline(time.Now().Add(12 * time.Second)) // client requests block until commit
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return err
	}
	var resp raft.Response
	if err := json.Unmarshal(line, &resp); err != nil {
		return err
	}
	if !resp.OK {
		return fmt.Errorf("rpc %s: %s", msgType, resp.Error)
	}
	if reply != nil {
		return json.Unmarshal(resp.Body, reply)
	}
	return nil
}

// Status asks one node for its full status.
func (c *Cluster) Status(id string) (*raft.StatusReply, error) {
	np, ok := c.Nodes[id]
	if !ok {
		return nil, fmt.Errorf("unknown node %s", id)
	}
	var st raft.StatusReply
	if err := RPC(np.Addr, raft.MsgGetStatus, struct{}{}, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

// FindLeader polls every reachable node and follows leader hints until one
// node says "I am leader" — the client-side discovery loop every Raft client
// implements somehow.
func (c *Cluster) FindLeader(timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, id := range c.order {
			st, err := c.Status(id)
			if err != nil {
				continue // down or partitioned from us; try the next
			}
			if st.Role == raft.Leader {
				return id, nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return "", fmt.Errorf("no leader found within %v", timeout)
}

// ClientRequest submits one KV op with our clientID/seq, retrying through
// leader discovery until commit or timeout.
func (c *Cluster) ClientRequest(op, key, value string) (*raft.ClientReply, error) {
	c.clientSeq++
	cmd := raft.Command{Op: op, Key: key, Value: value, ClientID: "ctl", Seq: c.clientSeq}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		leader, err := c.FindLeader(time.Until(deadline))
		if err != nil {
			break
		}
		var reply raft.ClientReply
		if err := RPC(c.Nodes[leader].Addr, raft.MsgClientRequest, &cmd, &reply); err != nil {
			time.Sleep(100 * time.Millisecond)
			continue // node died mid-request? rediscover and retry (dedup saves us)
		}
		if reply.Status == raft.StatusOK {
			return &reply, nil
		}
		time.Sleep(100 * time.Millisecond) // not_leader/timeout: rediscover
	}
	return nil, fmt.Errorf("request %s(%s) did not commit in time", op, key)
}

// Partition installs symmetric firewall rules realizing the given groups:
// every node blocks everyone outside its own group. Nodes not listed in any
// group form an implicit final group of leftovers.
func (c *Cluster) Partition(groups [][]string) error {
	side := map[string]int{}
	for gi, g := range groups {
		for _, id := range g {
			side[id] = gi + 1
		}
	}
	for _, id := range c.order {
		if side[id] == 0 {
			side[id] = 0 // leftover group
		}
	}
	var firstErr error
	for _, id := range c.order {
		blocked := []string{}
		for _, other := range c.order {
			if other != id && side[other] != side[id] {
				blocked = append(blocked, other)
			}
		}
		if !c.Running(id) {
			continue
		}
		err := RPC(c.Nodes[id].Addr, raft.MsgSetBlockedPeers, &raft.SetBlockedPeersArgs{Peers: blocked}, nil)
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("%s: %w", id, err)
		}
	}
	return firstErr
}

// Heal removes all firewall rules.
func (c *Cluster) Heal() error {
	var firstErr error
	for _, id := range c.order {
		if !c.Running(id) {
			continue
		}
		err := RPC(c.Nodes[id].Addr, raft.MsgSetBlockedPeers, &raft.SetBlockedPeersArgs{Peers: []string{}}, nil)
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("%s: %w", id, err)
		}
	}
	return firstErr
}

// AddServer drives the full add-server flow: spawn the new node empty (it
// idles — an empty config never campaigns), then ask the leader to admit it;
// the leader replicates membership+data (snapshot if needed) to it.
func (c *Cluster) AddServer(id string) (*raft.MembershipReply, error) {
	if err := c.AddNodeProc(id, ""); err != nil { // "" = join-only bootstrap
		return nil, err
	}
	if !c.Running(id) {
		if err := c.StartNode(id); err != nil {
			return nil, err
		}
		time.Sleep(300 * time.Millisecond) // let it bind its port
	}
	return c.membershipChange(raft.MsgAddServer, &raft.AddServerArgs{ID: id, Addr: c.Nodes[id].Addr})
}

// RemoveServer asks the leader to evict a node, then kills the evictee:
// a removed-but-running node would keep timing out and disturbing elections
// with RequestVotes (the dissertation discusses this exact nuisance).
func (c *Cluster) RemoveServer(id string) (*raft.MembershipReply, error) {
	reply, err := c.membershipChange(raft.MsgRemoveServer, &raft.RemoveServerArgs{ID: id})
	if err == nil && reply.Status == raft.StatusOK && c.Running(id) {
		time.Sleep(500 * time.Millisecond) // let a self-removed leader finish stepping down
		c.KillNode(id)
	}
	return reply, err
}

// membershipChange retries through leader discovery and the transient guard
// rejections ("retry" while the no-op commits, "in_progress" while a previous
// change lands).
func (c *Cluster) membershipChange(msgType string, args any) (*raft.MembershipReply, error) {
	deadline := time.Now().Add(15 * time.Second)
	var last raft.MembershipReply
	for time.Now().Before(deadline) {
		leader, err := c.FindLeader(time.Until(deadline))
		if err != nil {
			return nil, err
		}
		if err := RPC(c.Nodes[leader].Addr, msgType, args, &last); err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		switch last.Status {
		case raft.StatusOK, "rejected":
			return &last, nil
		default: // not_leader / retry / in_progress / timeout → again
			time.Sleep(200 * time.Millisecond)
		}
	}
	return &last, fmt.Errorf("membership change did not complete: %+v", last)
}

// ForceSnapshot triggers compaction on one node.
func (c *Cluster) ForceSnapshot(id string) (uint64, error) {
	var reply raft.ForceSnapshotReply
	if err := RPC(c.Nodes[id].Addr, raft.MsgForceSnapshot, struct{}{}, &reply); err != nil {
		return 0, err
	}
	return reply.SnapshotIndex, nil
}
