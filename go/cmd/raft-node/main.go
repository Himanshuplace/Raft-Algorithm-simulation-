// raft-node — one Raft server as one OS process.
//
// The orchestrator (raftctl) normally spawns these, but running them by hand
// in three terminals is a great way to SEE the algorithm:
//
//	go run ./cmd/raft-node --id n1 --addr 127.0.0.1:21001 \
//	    --peers n1=127.0.0.1:21001,n2=127.0.0.1:21002,n3=127.0.0.1:21003 \
//	    --data-dir ./data/n1
//
// ...and the same for n2/n3. Watch the stderr narration: timeouts, votes,
// a leader emerging. Then talk to one with netcat:
//
//	echo '{"type":"GetStatus","from":"you","body":{}}' | nc 127.0.0.1 21001
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	"raftsim/raft"
)

func main() {
	id := flag.String("id", "", "this node's ID, e.g. n1")
	addr := flag.String("addr", "", "listen address, e.g. 127.0.0.1:21001")
	peersFlag := flag.String("peers", "", "bootstrap cluster: id=addr,id=addr,... (ignored once disk state exists; empty = join-only node that never campaigns)")
	dataDir := flag.String("data-dir", "", "directory for raft-state.json / snapshot.json")
	traceAddr := flag.String("trace-addr", "", "visualizer trace sink, e.g. 127.0.0.1:22000 (optional)")
	flag.Parse()

	if *id == "" || *addr == "" || *dataDir == "" {
		fmt.Fprintln(os.Stderr, "usage: raft-node --id n1 --addr host:port --data-dir DIR [--peers id=addr,...] [--trace-addr host:port]")
		os.Exit(2)
	}

	// Parse "n1=127.0.0.1:21001,n2=..." into the bootstrap config map.
	peers := map[string]string{}
	if *peersFlag != "" {
		for _, pair := range strings.Split(*peersFlag, ",") {
			kv := strings.SplitN(pair, "=", 2)
			if len(kv) != 2 {
				log.Fatalf("bad --peers entry %q (want id=addr)", pair)
			}
			peers[kv[0]] = kv[1]
		}
	}

	// Order of bring-up:
	//   1. bind the port (fail fast on collisions, before touching disk)
	//   2. restore Raft state from disk
	//   3. install the dispatch bridge transport→node
	//   4. start accepting and start the Raft goroutines
	transport, err := raft.NewTCPTransport(*addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}

	logger := log.New(os.Stderr, "", log.Ltime|log.Lmicroseconds)
	rf, err := raft.NewRaft(raft.Config{
		ID:        *id,
		Addr:      *addr,
		Peers:     peers,
		DataDir:   *dataDir,
		Transport: transport,
		Tracer:    raft.NewTracer(*traceAddr),
		Logger:    logger,
		Opts:      raft.DefaultOptions(),
	})
	if err != nil {
		log.Fatalf("restore state: %v", err)
	}

	node := raft.NewNode(rf)
	transport.Dispatch = node.Dispatch

	rf.Start()
	logger.Printf("[%s] listening on %s (peers: %s)", *id, *addr, *peersFlag)
	transport.Serve() // blocks until the listener closes (i.e. forever / kill)
}
