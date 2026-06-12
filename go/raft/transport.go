// transport.go — the real network: newline-delimited JSON over TCP.
//
// This is the hand-rolled RPC layer described in docs/protocol.md §1. The
// whole trick fits in one sentence: open a TCP connection, write one JSON
// object on one line, read one JSON object on one line, close. You can
// impersonate it from a shell:
//
//	echo '{"type":"GetStatus","from":"debug","body":{}}' | nc 127.0.0.1 21001
//
// What real RPC stacks add on top of this (and why we don't): persistent
// connections + request IDs (saves the TCP handshake per call), binary
// encodings (saves bytes), streaming, auth, compression. None of it changes
// the Raft logic one bit — which is the lesson of the Transport interface.
package raft

import (
	"bufio"
	"encoding/json"
	"net"
	"time"
)

// Wire timing. Generous relative to the 400–800 ms election timeout: a slow
// RPC should look slow, not dead. ReadTimeout is long because ClientRequest
// legitimately blocks until commit (up to its own 5 s budget).
const (
	dialTimeout  = 1 * time.Second
	readTimeout  = 8 * time.Second
	writeTimeout = 2 * time.Second
)

// TCPTransport implements Transport (the Send side) and owns the listening
// socket (the receive side). Dispatch is the bridge upward: the Node installs
// its handler here, and every inbound envelope flows through it.
type TCPTransport struct {
	listener net.Listener
	// Dispatch returns nil to mean "drop silently" — that is how the
	// simulated firewall makes us look partitioned to a blocked peer: the
	// connection just closes, no response, exactly like a network black hole.
	Dispatch func(*Envelope) *Response
}

// NewTCPTransport binds the listen socket immediately (so port collisions
// fail fast at startup) but doesn't accept until Serve.
func NewTCPTransport(listenAddr string) (*TCPTransport, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	return &TCPTransport{listener: ln}, nil
}

// Serve accepts forever, one goroutine per connection. With one-RPC-per-
// connection framing, "per connection" and "per request" are the same thing,
// so a stuck handler can never head-of-line-block other requests.
func (t *TCPTransport) Serve() {
	for {
		conn, err := t.listener.Accept()
		if err != nil {
			return // listener closed = node shutting down
		}
		go t.handleConn(conn)
	}
}

// handleConn runs one request/response exchange.
func (t *TCPTransport) handleConn(conn net.Conn) {
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(readTimeout))

	// Read exactly one line = one request envelope.
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return
	}
	var env Envelope
	if err := json.Unmarshal(line, &env); err != nil {
		writeResponse(conn, &Response{OK: false, Error: "malformed JSON: " + err.Error()})
		return
	}

	resp := t.Dispatch(&env)
	if resp == nil {
		return // firewall drop: close without answering (see Dispatch doc)
	}
	writeResponse(conn, resp)
}

func writeResponse(conn net.Conn, resp *Response) {
	b, err := json.Marshal(resp)
	if err != nil {
		return
	}
	conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	conn.Write(append(b, '\n'))
}

// Send implements the Transport interface: dial, one line out, one line in.
// Any failure — refused, timeout, EOF — collapses to an error, which Raft
// treats as silence. That uniformity is faithful to the asynchronous-network
// model the algorithm is proven in: you cannot tell a dead peer from a slow
// one, so the code never tries.
func (t *TCPTransport) Send(toID, addr string, env *Envelope) (*Response, error) {
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	b, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return nil, err
	}

	conn.SetReadDeadline(time.Now().Add(readTimeout))
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return nil, err // includes the firewall's silent close (EOF)
	}
	var resp Response
	if err := json.Unmarshal(line, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Close shuts the listener; in-flight connection goroutines finish naturally.
func (t *TCPTransport) Close() error { return t.listener.Close() }

// Addr reports the actual bound address (useful with ":0" test listeners).
func (t *TCPTransport) Addr() string {
	if t.listener == nil {
		return ""
	}
	return t.listener.Addr().String()
}
