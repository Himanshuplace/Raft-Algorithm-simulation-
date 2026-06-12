// transport.rs — the real network: newline-delimited JSON over TCP.
//
// This is the hand-rolled RPC layer described in docs/protocol.md §1. The
// whole trick fits in one sentence: open a TCP connection, write one JSON
// object on one line, read one JSON object on one line, close. You can
// impersonate it from a shell:
//
//   echo '{"type":"GetStatus","from":"debug","body":{}}' | nc 127.0.0.1 31001
//
// What real RPC stacks add on top of this (and why we don't): persistent
// connections + request IDs, binary encodings, streaming, auth, compression.
// None of it changes the Raft logic one bit — which is the lesson of the
// Transport trait below.
//
// Cross-language note: Go's Transport is an interface with one method Send.
// Ours is a trait object (Arc<dyn Transport>) so the algorithm can be handed
// either the real TCP transport or the in-memory fake without knowing which —
// Send + Sync bounds let it cross thread boundaries.

use crate::messages::{Envelope, Response};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Transport is the one seam between the algorithm and the outside world.
pub trait Transport: Send + Sync {
    // send delivers one request and waits for the response (or an error — Raft
    // treats every error the same way: as silence, per the paper).
    fn send(&self, to_id: &str, addr: &str, env: &Envelope) -> Result<Response, String>;
}

// Wire timing. Generous relative to the 400–800 ms election timeout: a slow
// RPC should look slow, not dead. read_timeout is long because ClientRequest
// legitimately blocks until commit (up to its own 5 s budget).
const DIAL_TIMEOUT: Duration = Duration::from_secs(1);
const READ_TIMEOUT: Duration = Duration::from_secs(8);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

// Dispatch is the handler the Node installs: every inbound envelope flows
// through it. Returning None means "drop silently" — the transport closes the
// connection without a response, which is exactly what a network partition
// feels like from the sender's side.
//
// We store it behind a Mutex<Option<...>> because the listener is created
// before the Node exists (to fail fast on port collisions); the Node installs
// the dispatcher right after. Box<dyn Fn... + Send + Sync>.
pub type Dispatcher = Box<dyn Fn(&Envelope) -> Option<Response> + Send + Sync>;

// TcpTransport implements Transport (the send side) and owns the listening
// socket (the receive side).
pub struct TcpTransport {
    listener: TcpListener,
    dispatch: Mutex<Option<Arc<Dispatcher>>>,
}

impl TcpTransport {
    // new binds the listen socket immediately (so port collisions fail fast at
    // startup) but doesn't accept until serve.
    pub fn new(listen_addr: &str) -> Result<Arc<TcpTransport>, String> {
        let listener =
            TcpListener::bind(listen_addr).map_err(|e| format!("listen {}: {}", listen_addr, e))?;
        Ok(Arc::new(TcpTransport {
            listener,
            dispatch: Mutex::new(None),
        }))
    }

    // set_dispatch installs the Node's handler (the bridge transport→node).
    pub fn set_dispatch(&self, d: Dispatcher) {
        *self.dispatch.lock().unwrap() = Some(Arc::new(d));
    }

    // addr reports the actual bound address (useful with ":0" test listeners).
    pub fn addr(&self) -> String {
        self.listener
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_default()
    }

    // serve accepts forever, one thread per connection. With one-RPC-per-
    // connection framing, "per connection" and "per request" are the same
    // thing, so a stuck handler can never head-of-line-block other requests.
    pub fn serve(self: &Arc<Self>) {
        for stream in self.listener.incoming() {
            match stream {
                Ok(conn) => {
                    let me = Arc::clone(self);
                    std::thread::spawn(move || me.handle_conn(conn));
                }
                Err(_) => return, // listener closed = node shutting down
            }
        }
    }

    // handle_conn runs one request/response exchange.
    fn handle_conn(&self, mut conn: TcpStream) {
        let _ = conn.set_read_timeout(Some(READ_TIMEOUT));

        // Read exactly one line = one request envelope.
        let mut line = String::new();
        {
            let mut reader = BufReader::new(conn.try_clone().expect("clone conn"));
            if reader.read_line(&mut line).is_err() || line.is_empty() {
                return;
            }
        }
        let env: Envelope = match serde_json::from_str(&line) {
            Ok(e) => e,
            Err(e) => {
                write_response(
                    &mut conn,
                    &Response {
                        ok: false,
                        error: format!("malformed JSON: {}", e),
                        body: None,
                    },
                );
                return;
            }
        };

        let dispatch = self.dispatch.lock().unwrap().clone();
        let resp = match dispatch {
            Some(d) => d(&env),
            None => return,
        };
        match resp {
            Some(r) => write_response(&mut conn, &r),
            None => {} // firewall drop: close without answering
        }
    }
}

fn write_response(conn: &mut TcpStream, resp: &Response) {
    let b = match serde_json::to_vec(resp) {
        Ok(b) => b,
        Err(_) => return,
    };
    let _ = conn.set_write_timeout(Some(WRITE_TIMEOUT));
    let mut line = b;
    line.push(b'\n');
    let _ = conn.write_all(&line);
}

impl Transport for TcpTransport {
    // send implements the Transport trait: dial, one line out, one line in.
    // Any failure — refused, timeout, EOF — collapses to an Err, which Raft
    // treats as silence. That uniformity is faithful to the asynchronous-network
    // model the algorithm is proven in: you cannot tell a dead peer from a slow
    // one, so the code never tries.
    fn send(&self, _to_id: &str, addr: &str, env: &Envelope) -> Result<Response, String> {
        let socket_addr = addr
            .parse()
            .map_err(|e| format!("bad addr {}: {}", addr, e))?;
        let mut conn = TcpStream::connect_timeout(&socket_addr, DIAL_TIMEOUT)
            .map_err(|e| format!("dial {}: {}", addr, e))?;

        let b = serde_json::to_vec(env).map_err(|e| format!("marshal: {}", e))?;
        let _ = conn.set_write_timeout(Some(WRITE_TIMEOUT));
        let mut line = b;
        line.push(b'\n');
        conn.write_all(&line).map_err(|e| format!("write: {}", e))?;

        let _ = conn.set_read_timeout(Some(READ_TIMEOUT));
        let mut resp_line = String::new();
        let mut reader = BufReader::new(conn);
        reader
            .read_line(&mut resp_line)
            .map_err(|e| format!("read: {}", e))?;
        if resp_line.is_empty() {
            return Err("eof (firewall silent close)".to_string()); // firewall's silent close
        }
        let resp: Response =
            serde_json::from_str(&resp_line).map_err(|e| format!("parse: {}", e))?;
        Ok(resp)
    }
}
