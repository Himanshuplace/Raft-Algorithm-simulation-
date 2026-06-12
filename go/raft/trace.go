// trace.go — the node's "flight recorder", and the data feed for visualise/.
//
// Every interesting step in the algorithm calls rf.trace(...). Each call
// captures the SOURCE FILE AND LINE of the call site (via runtime.Caller),
// a human explanation, and a full snapshot of the node's visible state.
// Events are streamed as NDJSON over one long-lived TCP connection to the
// visualizer (--trace-addr), which feeds the debugger-like web UI: click an
// event there and it highlights this exact line of this exact file.
//
// Design constraints that shaped this file:
//   - trace() is called while holding rf.mu, so it must NEVER block: events
//     go into a buffered channel and a separate writer goroutine does the
//     network I/O. If the buffer fills (visualizer too slow / not running),
//     events are dropped — tracing must never be able to deadlock Raft.
//   - Tracing is optional: with no --trace-addr every emit is a cheap no-op.
package raft

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"runtime"
	"strings"
	"time"
)

// TraceRPC annotates an event that is about an RPC crossing the wire.
type TraceRPC struct {
	Dir  string `json:"dir"`  // "send" | "recv" | "drop"
	Peer string `json:"peer"` // the other endpoint
	Type string `json:"type"` // RPC name, e.g. "AppendEntries"
}

// TraceState is the post-event snapshot of everything the UI draws per node.
type TraceState struct {
	Term              uint64            `json:"term"`
	Role              string            `json:"role"`
	VotedFor          string            `json:"votedFor"`
	LeaderHint        string            `json:"leaderHint"`
	CommitIndex       uint64            `json:"commitIndex"`
	LastApplied       uint64            `json:"lastApplied"`
	LogFirstIndex     uint64            `json:"logFirstIndex"`
	LogLastIndex      uint64            `json:"logLastIndex"`
	SnapshotLastIndex uint64            `json:"snapshotLastIndex"`
	Config            map[string]string `json:"config"`
	BlockedPeers      []string          `json:"blockedPeers"`
	Log               []LogEntry        `json:"log"` // tail of the live log (≤ logTailLen entries)
}

// TraceEvent is one line of the NDJSON stream — see docs/protocol.md §9.
type TraceEvent struct {
	TS    int64      `json:"ts"` // ms since epoch (sender's clock)
	Node  string     `json:"node"`
	Addr  string     `json:"addr"`
	Event string     `json:"event"`
	Msg   string     `json:"msg"`
	File  string     `json:"file"` // repo-relative, e.g. "go/raft/election.go"
	Line  int        `json:"line"`
	Func  string     `json:"func"`
	Lang  string     `json:"lang"` // "go" — the UI shows which implementation is running
	RPC   *TraceRPC  `json:"rpc,omitempty"`
	State TraceState `json:"state"`
}

// logTailLen bounds how much of the log rides along in each event. Enough for
// the UI to draw meaningful per-node log diagrams, small enough to be cheap.
const logTailLen = 12

// Tracer owns the connection to the visualizer. Zero-value-safe: a nil or
// disabled tracer ignores emits.
type Tracer struct {
	ch chan []byte // serialized events awaiting the writer goroutine
}

// NewTracer dials the visualizer. A failed dial only disables tracing — a
// node must run identically whether or not anyone is watching it.
func NewTracer(traceAddr string) *Tracer {
	if traceAddr == "" {
		return nil
	}
	conn, err := net.DialTimeout("tcp", traceAddr, 2*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "trace: cannot reach visualizer at %s (%v) — tracing disabled\n", traceAddr, err)
		return nil
	}
	t := &Tracer{ch: make(chan []byte, 4096)}
	go func() { // the only goroutine that touches the socket
		defer conn.Close()
		for line := range t.ch {
			if _, err := conn.Write(line); err != nil {
				return // visualizer went away; drain silently ever after
			}
		}
	}()
	return t
}

// emit hands one serialized event to the writer, dropping it if the buffer is
// full. Dropping is correct here: the trace is an observation aid and must
// never apply backpressure to the algorithm it observes.
func (t *Tracer) emit(line []byte) {
	if t == nil {
		return
	}
	select {
	case t.ch <- line:
	default: // visualizer too slow — drop rather than block Raft
	}
}

// trace records one event. MUST be called with rf.mu held — it reads Raft
// state to build the snapshot. It never blocks (see Tracer.emit).
//
// skip levels: 0 = trace itself, 1 = our caller (the interesting line).
func (rf *Raft) trace(event, msg string, rpc *TraceRPC) {
	// Console narration is always on — running a node in a terminal IS a
	// simulation view, even without the web UI.
	rf.logger.Printf("[%s] %-17s %s", rf.id, event, msg)

	if rf.tracer == nil {
		return
	}
	pc, file, line, _ := runtime.Caller(1)
	fn := "?"
	if f := runtime.FuncForPC(pc); f != nil {
		name := f.Name() // e.g. "raftsim/raft.(*Raft).startElection"
		if i := strings.LastIndex(name, "."); i >= 0 {
			fn = name[i+1:]
		} else {
			fn = name
		}
	}

	ev := TraceEvent{
		TS:    time.Now().UnixMilli(),
		Node:  rf.id,
		Addr:  rf.addr,
		Event: event,
		Msg:   msg,
		File:  repoRelative(file),
		Line:  line,
		Func:  fn,
		Lang:  "go",
		RPC:   rpc,
		State: rf.snapshotStateLocked(),
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	rf.tracer.emit(append(b, '\n'))
}

// snapshotStateLocked copies the visible state for one TraceEvent (mu held).
func (rf *Raft) snapshotStateLocked() TraceState {
	tail := rf.log.entries
	if len(tail) > logTailLen {
		tail = tail[len(tail)-logTailLen:]
	}
	logCopy := make([]LogEntry, len(tail))
	copy(logCopy, tail)

	cfg := make(map[string]string, len(rf.config))
	for k, v := range rf.config {
		cfg[k] = v
	}
	blocked := make([]string, 0, len(rf.blockedPeers))
	for p := range rf.blockedPeers {
		blocked = append(blocked, p)
	}

	return TraceState{
		Term:              rf.currentTerm,
		Role:              rf.role,
		VotedFor:          rf.votedFor,
		LeaderHint:        rf.leaderHint,
		CommitIndex:       rf.commitIndex,
		LastApplied:       rf.lastApplied,
		LogFirstIndex:     rf.log.firstIndex(),
		LogLastIndex:      rf.log.lastIndex(),
		SnapshotLastIndex: rf.log.lastIncludedIndex,
		Config:            cfg,
		BlockedPeers:      blocked,
		Log:               logCopy,
	}
}

// repoRelative trims an absolute build path down to "go/raft/file.go" so the
// visualizer can fetch the matching source no matter where the binary was
// compiled.
func repoRelative(path string) string {
	if i := strings.LastIndex(path, "/go/"); i >= 0 {
		return path[i+1:]
	}
	return path
}
