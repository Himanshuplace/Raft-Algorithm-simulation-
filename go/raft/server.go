// server.go — the Node: glue between transport, Raft core, and the admin
// surface. Every inbound envelope, whatever transport it arrived on, lands
// in Node.Dispatch, which:
//
//  1. applies the INBOUND half of the simulated firewall,
//  2. routes by envelope type to the matching handler,
//  3. wraps the handler's reply back into a Response.
//
// Keeping dispatch out of the Raft core means the core never knows whether
// it is running over real TCP (production-ish) or the in-memory fake (tests).
package raft

import (
	"encoding/json"
	"os"
	"time"
)

// Node is one running Raft participant plus its plumbing.
type Node struct {
	Raft *Raft
	// OnExit implements the `Exit` admin RPC (simulated crash). Real nodes
	// die with os.Exit; tests override it to something less dramatic.
	OnExit func()
}

// NewNode wires a Raft instance into a dispatchable unit.
func NewNode(rf *Raft) *Node {
	return &Node{
		Raft:   rf,
		OnExit: func() { os.Exit(1) },
	}
}

// Dispatch handles one request envelope. Returning nil means "drop silently"
// — the transport closes the connection without a response, which is exactly
// what a network partition feels like from the sender's side.
func (n *Node) Dispatch(env *Envelope) *Response {
	rf := n.Raft

	// A killed node answers nothing — tests rely on Kill() being total.
	rf.mu.Lock()
	if rf.dead {
		rf.mu.Unlock()
		return nil
	}
	rf.mu.Unlock()

	// ── INBOUND firewall half ── (outbound half lives in sendRPC). Both
	// halves run on BOTH sides of a partition, so blocking is symmetric even
	// if an admin only managed to configure one side.
	rf.mu.Lock()
	if rf.blockedPeers[env.From] {
		rf.trace("rpc_dropped", env.Type+" from "+env.From+" dropped by firewall (partition)", &TraceRPC{Dir: "drop", Peer: env.From, Type: env.Type})
		rf.mu.Unlock()
		return nil
	}
	rf.mu.Unlock()

	switch env.Type {

	// ── Raft-internal RPCs ──
	case MsgRequestVote:
		var args RequestVoteArgs
		if err := json.Unmarshal(env.Body, &args); err != nil {
			return errResponse(err)
		}
		return okResponse(rf.HandleRequestVote(&args))

	case MsgAppendEntries:
		var args AppendEntriesArgs
		if err := json.Unmarshal(env.Body, &args); err != nil {
			return errResponse(err)
		}
		return okResponse(rf.HandleAppendEntries(&args))

	case MsgInstallSnapshot:
		var args InstallSnapshotArgs
		if err := json.Unmarshal(env.Body, &args); err != nil {
			return errResponse(err)
		}
		return okResponse(rf.HandleInstallSnapshot(&args))

	// ── Client RPC ──
	case MsgClientRequest:
		var cmd Command
		if err := json.Unmarshal(env.Body, &cmd); err != nil {
			return errResponse(err)
		}
		// Blocks until committed+applied (or not_leader/timeout). We are on
		// a per-connection goroutine, so blocking here stalls nobody else.
		return okResponse(rf.Submit(cmd))

	// ── Admin RPCs ──
	case MsgGetStatus:
		return okResponse(rf.Status())

	case MsgSetBlockedPeers:
		var args SetBlockedPeersArgs
		if err := json.Unmarshal(env.Body, &args); err != nil {
			return errResponse(err)
		}
		return okResponse(SetBlockedPeersReply{Blocked: rf.SetBlockedPeers(args.Peers)})

	case MsgAddServer:
		var args AddServerArgs
		if err := json.Unmarshal(env.Body, &args); err != nil {
			return errResponse(err)
		}
		return okResponse(rf.AddServer(args.ID, args.Addr))

	case MsgRemoveServer:
		var args RemoveServerArgs
		if err := json.Unmarshal(env.Body, &args); err != nil {
			return errResponse(err)
		}
		return okResponse(rf.RemoveServer(args.ID))

	case MsgForceSnapshot:
		return okResponse(ForceSnapshotReply{SnapshotIndex: rf.ForceSnapshot()})

	case MsgExit:
		// Simulated crash. Ack first (so the orchestrator knows the order
		// landed), then die unceremoniously — no cleanup, no flushing:
		// recovering from THIS is what persist.go exists for.
		rf.mu.Lock()
		rf.trace("node_start", "Exit requested — simulating crash", nil)
		rf.mu.Unlock()
		go func() {
			time.Sleep(50 * time.Millisecond) // let the ack out the door
			n.OnExit()
		}()
		return okResponse(struct{}{})

	default:
		return &Response{OK: false, Error: "unknown RPC type: " + env.Type}
	}
}

func okResponse(body any) *Response {
	b, err := json.Marshal(body)
	if err != nil {
		return errResponse(err)
	}
	return &Response{OK: true, Body: b}
}

func errResponse(err error) *Response {
	return &Response{OK: false, Error: err.Error()}
}
