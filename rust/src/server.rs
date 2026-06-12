// server.rs — the Node: glue between transport, Raft core, and the admin
// surface. Every inbound envelope, whatever transport it arrived on, lands in
// Node::dispatch, which:
//
//   1. applies the INBOUND half of the simulated firewall,
//   2. routes by envelope type to the matching handler,
//   3. wraps the handler's reply back into a Response.
//
// Keeping dispatch out of the Raft core means the core never knows whether it
// is running over real TCP (production-ish) or the in-memory fake (tests).

use crate::messages::*;
use crate::raft::Raft;
use crate::trace::TraceRpc;
use crate::trace;
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;

// Node is one running Raft participant plus its plumbing.
pub struct Node {
    pub raft: Arc<Raft>,
    // on_exit implements the `Exit` admin RPC (simulated crash). Real nodes die
    // with process::exit; tests override it to something less dramatic.
    //
    // Cross-language note: Go stores `OnExit func()`. We store a boxed Fn behind
    // an Arc so the delayed-exit thread can move a clone in.
    pub on_exit: Arc<dyn Fn() + Send + Sync>,
}

impl Node {
    // new_node wires a Raft instance into a dispatchable unit.
    pub fn new(raft: Arc<Raft>) -> Arc<Node> {
        Arc::new(Node {
            raft,
            on_exit: Arc::new(|| std::process::exit(1)),
        })
    }

    // new_node_with_exit lets tests substitute a non-fatal exit handler.
    pub fn new_with_exit(raft: Arc<Raft>, on_exit: Arc<dyn Fn() + Send + Sync>) -> Arc<Node> {
        Arc::new(Node { raft, on_exit })
    }

    // dispatch handles one request envelope. Returning None means "drop
    // silently" — the transport closes the connection without a response, which
    // is exactly what a network partition feels like from the sender's side.
    pub fn dispatch(self: &Arc<Self>, env: &Envelope) -> Option<Response> {
        let rf = &self.raft;

        // A killed node answers nothing — tests rely on kill() being total.
        if rf.is_dead() {
            return None;
        }

        // ── INBOUND firewall half ── (outbound half lives in send_rpc). Both
        // halves run on BOTH sides of a partition, so blocking is symmetric even
        // if an admin only managed to configure one side.
        {
            let st = rf.inner.lock().unwrap();
            if st.blocked_peers.get(&env.from).copied().unwrap_or(false) {
                let m = format!(
                    "{} from {} dropped by firewall (partition)",
                    env.typ, env.from
                );
                trace!(
                    rf.as_ref(),
                    &st,
                    "rpc_dropped",
                    m,
                    Some(TraceRpc {
                        dir: "drop".to_string(),
                        peer: env.from.clone(),
                        typ: env.typ.clone(),
                    })
                );
                return None;
            }
        }

        match env.typ.as_str() {
            // ── Raft-internal RPCs ──
            s if s == MSG_REQUEST_VOTE => match parse(&env.body) {
                Ok(args) => ok_response(&rf.handle_request_vote(&args)),
                Err(e) => err_response(&e),
            },
            s if s == MSG_APPEND_ENTRIES => match parse(&env.body) {
                Ok(args) => ok_response(&rf.handle_append_entries(&args)),
                Err(e) => err_response(&e),
            },
            s if s == MSG_INSTALL_SNAPSHOT => match parse(&env.body) {
                Ok(args) => ok_response(&rf.handle_install_snapshot(&args)),
                Err(e) => err_response(&e),
            },

            // ── Client RPC ──
            s if s == MSG_CLIENT_REQUEST => match parse::<Command>(&env.body) {
                // Blocks until committed+applied (or not_leader/timeout). We are
                // on a per-connection thread, so blocking here stalls nobody else.
                Ok(cmd) => ok_response(&rf.submit(cmd)),
                Err(e) => err_response(&e),
            },

            // ── Admin RPCs ──
            s if s == MSG_GET_STATUS => ok_response(&rf.status()),

            s if s == MSG_SET_BLOCKED_PEERS => match parse::<SetBlockedPeersArgs>(&env.body) {
                Ok(args) => ok_response(&SetBlockedPeersReply {
                    blocked: rf.set_blocked_peers(args.peers),
                }),
                Err(e) => err_response(&e),
            },

            s if s == MSG_ADD_SERVER => match parse::<AddServerArgs>(&env.body) {
                Ok(args) => ok_response(&rf.add_server(&args.id, &args.addr)),
                Err(e) => err_response(&e),
            },

            s if s == MSG_REMOVE_SERVER => match parse::<RemoveServerArgs>(&env.body) {
                Ok(args) => ok_response(&rf.remove_server(&args.id)),
                Err(e) => err_response(&e),
            },

            s if s == MSG_FORCE_SNAPSHOT => ok_response(&ForceSnapshotReply {
                snapshot_index: rf.force_snapshot(),
            }),

            s if s == MSG_EXIT => {
                // Simulated crash. Ack first (so the orchestrator knows the order
                // landed), then die unceremoniously — no cleanup, no flushing:
                // recovering from THIS is what persist.rs exists for.
                {
                    let st = rf.inner.lock().unwrap();
                    trace!(rf.as_ref(), &st, "node_start", "Exit requested — simulating crash");
                }
                let on_exit = Arc::clone(&self.on_exit);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(50)); // let the ack out the door
                    (on_exit)();
                });
                // Empty body object {} — matches Go's okResponse(struct{}{}).
                Some(Response {
                    ok: true,
                    error: String::new(),
                    body: Some(serde_json::json!({})),
                })
            }

            other => Some(Response {
                ok: false,
                error: format!("unknown RPC type: {}", other),
                body: None,
            }),
        }
    }
}

// parse decodes the envelope body into the handler's arg type (Go: json.Unmarshal
// of env.Body). serde_json::from_value clones the parsed tree.
fn parse<T: serde::de::DeserializeOwned>(body: &serde_json::Value) -> Result<T, String> {
    serde_json::from_value(body.clone()).map_err(|e| e.to_string())
}

fn ok_response<T: Serialize>(body: &T) -> Option<Response> {
    match serde_json::to_value(body) {
        Ok(v) => Some(Response {
            ok: true,
            error: String::new(),
            body: Some(v),
        }),
        Err(e) => err_response(&e.to_string()),
    }
}

fn err_response(err: &str) -> Option<Response> {
    Some(Response {
        ok: false,
        error: err.to_string(),
        body: None,
    })
}
