// visualise/server — the bridge between running Raft clusters and the
// debugger-like web UI in visualise/web.
//
// Three jobs, three interfaces:
//
//  1. TRACE SINK (--trace-listen, default 127.0.0.1:22000): every raft-node
//     started with --trace-addr pointing here opens one TCP connection and
//     streams NDJSON trace events (docs/protocol.md §9). Each event carries
//     the SOURCE FILE AND LINE that emitted it — the raw material for the
//     "debugger view".
//
//  2. WEB SERVER (--listen, default 127.0.0.1:8080):
//     /            the single-page UI (visualise/web/)
//     /events      Server-Sent Events: replays the event ring buffer, then
//                  streams live. SSE = plain HTTP, no websocket machinery.
//     /source?file=go/raft/election.go
//                  source files for the code panel (restricted to the repo).
//     /control     POST {action,...}: the browser's buttons. The server
//                  performs real RPCs against the nodes (it knows their
//                  addresses from the events they sent).
//
//  3. NOTHING ELSE. It spawns no processes and holds no truth: kill it and
//     the cluster doesn't notice. All cluster state on screen is replayed
//     from what the nodes themselves reported.
//
// Works identically for the Go and the Rust cluster — both emit the same
// event schema (the `lang` field tells the UI which source tree to open).
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ─────────────────────────────── event hub ───────────────────────────────

// hub fan-outs trace events to all connected browsers and remembers the last
// ringSize events so a browser that connects mid-run can replay history.
type hub struct {
	mu      sync.Mutex
	seq     int64
	ring    []json.RawMessage // each already has "seq" injected
	subs    map[chan json.RawMessage]struct{}
	nodes   map[string]nodeInfo // latest addr per node, learned from events
	started time.Time
}

type nodeInfo struct {
	Addr     string
	LastSeen time.Time
}

const ringSize = 8000

func newHub() *hub {
	return &hub{
		subs:    map[chan json.RawMessage]struct{}{},
		nodes:   map[string]nodeInfo{},
		started: time.Now(),
	}
}

// publish assigns a sequence number, archives, and fans out (non-blocking:
// a stuck browser loses events rather than stalling everyone).
func (h *hub) publish(raw map[string]any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.seq++
	raw["seq"] = h.seq
	b, err := json.Marshal(raw)
	if err != nil {
		return
	}
	h.ring = append(h.ring, b)
	if len(h.ring) > ringSize {
		h.ring = h.ring[len(h.ring)-ringSize:]
	}
	for ch := range h.subs {
		select {
		case ch <- b:
		default:
		}
	}
}

func (h *hub) subscribe() (ch chan json.RawMessage, replay []json.RawMessage) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ch = make(chan json.RawMessage, 512)
	h.subs[ch] = struct{}{}
	return ch, append([]json.RawMessage{}, h.ring...)
}

func (h *hub) unsubscribe(ch chan json.RawMessage) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.subs, ch)
}

// rememberNode keeps the node→address registry the /control endpoint uses.
func (h *hub) rememberNode(id, addr string) {
	if id == "" || addr == "" {
		return
	}
	h.mu.Lock()
	h.nodes[id] = nodeInfo{Addr: addr, LastSeen: time.Now()}
	h.mu.Unlock()
}

func (h *hub) nodeAddrs() map[string]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[string]string{}
	for id, info := range h.nodes {
		out[id] = info.Addr
	}
	return out
}

// ─────────────────────────────── trace sink ───────────────────────────────

// serveTraceSink accepts node connections and pumps their NDJSON events into
// the hub. One goroutine per node connection; a dropped connection emits a
// synthetic node_down event so the UI can gray the node out instantly.
func serveTraceSink(h *hub, addr string) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("trace sink listen %s: %v", addr, err)
	}
	log.Printf("trace sink listening on %s (point raft-node --trace-addr here)", addr)
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go func(conn net.Conn) {
			defer conn.Close()
			var lastNode, lastAddr, lastLang string
			sc := bufio.NewScanner(conn)
			sc.Buffer(make([]byte, 0, 1<<20), 1<<20) // events with log tails can be chunky
			for sc.Scan() {
				var raw map[string]any
				if err := json.Unmarshal(sc.Bytes(), &raw); err != nil {
					continue // garbage line; not worth killing the stream over
				}
				if n, _ := raw["node"].(string); n != "" {
					lastNode = n
				}
				if a, _ := raw["addr"].(string); a != "" {
					lastAddr = a
				}
				if l, _ := raw["lang"].(string); l != "" {
					lastLang = l
				}
				h.rememberNode(lastNode, lastAddr)
				h.publish(raw)
			}
			// Stream ended = node died (or was killed). Tell the UI.
			if lastNode != "" {
				h.publish(map[string]any{
					"ts": time.Now().UnixMilli(), "node": lastNode, "addr": lastAddr,
					"event": "node_down", "lang": lastLang,
					"msg": "trace connection closed — process exited or was killed",
				})
			}
		}(conn)
	}
}

// ─────────────────────────────── web server ───────────────────────────────

// handleEvents is the SSE endpoint: replay the ring, then stream live.
func handleEvents(h *hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", 500)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")

		ch, replay := h.subscribe()
		defer h.unsubscribe(ch)
		for _, b := range replay {
			fmt.Fprintf(w, "data: %s\n\n", b)
		}
		flusher.Flush()

		heartbeat := time.NewTicker(15 * time.Second)
		defer heartbeat.Stop()
		for {
			select {
			case b := <-ch:
				fmt.Fprintf(w, "data: %s\n\n", b)
				flusher.Flush()
			case <-heartbeat.C:
				fmt.Fprint(w, ": ping\n\n") // keep proxies from closing us
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
		}
	}
}

// handleSource serves repo source files for the code panel — strictly jailed
// to the source trees so the browser cannot read arbitrary files.
func handleSource(repoRoot string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rel := r.URL.Query().Get("file")
		clean := filepath.Clean("/" + rel)[1:] // neutralize ../ tricks
		allowed := strings.HasPrefix(clean, "go/") || strings.HasPrefix(clean, "rust/") ||
			strings.HasPrefix(clean, "visualise/") || strings.HasPrefix(clean, "docs/")
		if !allowed {
			http.Error(w, "file outside the visible source trees", 403)
			return
		}
		b, err := os.ReadFile(filepath.Join(repoRoot, clean))
		if err != nil {
			http.Error(w, err.Error(), 404)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write(b)
	}
}

// ─────────────────────────────── /control ───────────────────────────────

// controlRequest is what the browser's buttons POST.
type controlRequest struct {
	Action string     `json:"action"` // submit|get|delete|crash|partition|heal|snapshot|add...
	Node   string     `json:"node"`   // target for crash/snapshot
	Key    string     `json:"key"`
	Value  string     `json:"value"`
	Groups [][]string `json:"groups"` // for partition
}

// rpc performs one NDJSON exchange — the same few lines as everywhere else;
// the protocol being trivial to reimplement IS the demonstration.
func rpc(addr, msgType string, body any, reply any) error {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	bb, _ := json.Marshal(body)
	env, _ := json.Marshal(map[string]any{"type": msgType, "from": "visualiser", "body": json.RawMessage(bb)})
	conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(append(env, '\n')); err != nil {
		return err
	}
	conn.SetReadDeadline(time.Now().Add(12 * time.Second))
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return err
	}
	var resp struct {
		OK    bool            `json:"ok"`
		Error string          `json:"error"`
		Body  json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(line, &resp); err != nil {
		return err
	}
	if !resp.OK {
		return fmt.Errorf("%s: %s", msgType, resp.Error)
	}
	if reply != nil {
		return json.Unmarshal(resp.Body, reply)
	}
	return nil
}

var clientSeq uint64 // the visualizer is one client identity ("visualiser")

func handleControl(h *hub) http.HandlerFunc {
	findLeader := func() (string, error) {
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			for id, addr := range h.nodeAddrs() {
				var st struct {
					Role string `json:"role"`
				}
				if err := rpc(addr, "GetStatus", struct{}{}, &st); err == nil && st.Role == "leader" {
					return id, nil
				}
			}
			time.Sleep(150 * time.Millisecond)
		}
		return "", fmt.Errorf("no reachable leader")
	}

	return func(w http.ResponseWriter, r *http.Request) {
		var req controlRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		addrs := h.nodeAddrs()
		fail := func(err error) {
			json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
		}
		okMsg := func(msg string) {
			json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": msg})
		}

		switch req.Action {
		case "submit", "get", "delete":
			op := map[string]string{"submit": "put", "get": "get", "delete": "delete"}[req.Action]
			leader, err := findLeader()
			if err != nil {
				fail(err)
				return
			}
			clientSeq++
			var reply struct {
				Status string `json:"status"`
				Value  string `json:"value"`
				Found  bool   `json:"found"`
			}
			err = rpc(addrs[leader], "ClientRequest", map[string]any{
				"op": op, "key": req.Key, "value": req.Value,
				"clientId": "visualiser", "seq": clientSeq,
			}, &reply)
			if err != nil {
				fail(err)
				return
			}
			switch {
			case reply.Status != "ok":
				okMsg("status: " + reply.Status)
			case op == "get" && !reply.Found:
				okMsg(req.Key + " = (not set)")
			case op == "get":
				okMsg(req.Key + " = " + reply.Value)
			default:
				okMsg("committed via " + leader)
			}

		case "crash":
			addr, ok := addrs[req.Node]
			if !ok {
				fail(fmt.Errorf("unknown node %s", req.Node))
				return
			}
			rpc(addr, "Exit", struct{}{}, nil) // it dies mid-reply; error is expected
			okMsg("sent Exit to " + req.Node + " (restart it from the raftctl REPL)")

		case "snapshot":
			addr, ok := addrs[req.Node]
			if !ok {
				fail(fmt.Errorf("unknown node %s", req.Node))
				return
			}
			var reply struct {
				SnapshotIndex uint64 `json:"snapshotIndex"`
			}
			if err := rpc(addr, "ForceSnapshot", struct{}{}, &reply); err != nil {
				fail(err)
				return
			}
			okMsg(fmt.Sprintf("%s compacted through index %d", req.Node, reply.SnapshotIndex))

		case "partition":
			// Same symmetric-firewall computation as the orchestrator's.
			side := map[string]int{}
			for gi, g := range req.Groups {
				for _, id := range g {
					side[id] = gi + 1
				}
			}
			for id, addr := range addrs {
				blocked := []string{}
				for other := range addrs {
					if other != id && side[other] != side[id] {
						blocked = append(blocked, other)
					}
				}
				rpc(addr, "SetBlockedPeers", map[string]any{"peers": blocked}, nil)
			}
			okMsg("partition installed")

		case "heal":
			for _, addr := range addrs {
				rpc(addr, "SetBlockedPeers", map[string]any{"peers": []string{}}, nil)
			}
			okMsg("all partitions healed")

		default:
			fail(fmt.Errorf("unknown action %q", req.Action))
		}
	}
}

// ─────────────────────────────── main ───────────────────────────────

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "web UI address")
	traceListen := flag.String("trace-listen", "127.0.0.1:22000", "trace sink address (nodes' --trace-addr)")
	repoRoot := flag.String("repo-root", "", "repository root for /source (default: auto-detect from binary/cwd)")
	flag.Parse()

	root := *repoRoot
	if root == "" {
		root = detectRepoRoot()
	}
	webDir := filepath.Join(root, "visualise", "web")
	if _, err := os.Stat(filepath.Join(webDir, "index.html")); err != nil {
		log.Fatalf("cannot find web UI at %s — pass --repo-root", webDir)
	}

	h := newHub()
	go serveTraceSink(h, *traceListen)

	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.Dir(webDir)))
	mux.HandleFunc("/events", handleEvents(h))
	mux.HandleFunc("/source", handleSource(root))
	mux.HandleFunc("/control", handleControl(h))

	log.Printf("visualizer UI:  http://%s", *listen)
	log.Printf("repo root:      %s", root)
	log.Printf("now start a cluster with tracing, e.g.:")
	log.Printf("  go/bin/raftctl repl --nodes 3 --trace-addr %s", *traceListen)
	log.Fatal(http.ListenAndServe(*listen, mux))
}

// detectRepoRoot walks up from cwd looking for the visualise/web marker.
func detectRepoRoot() string {
	dir, _ := os.Getwd()
	for d := dir; d != "/" && d != ""; d = filepath.Dir(d) {
		if _, err := os.Stat(filepath.Join(d, "visualise", "web", "index.html")); err == nil {
			return d
		}
	}
	return dir
}
