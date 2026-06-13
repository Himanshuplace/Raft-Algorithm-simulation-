# Wire Protocol Specification

Both the Go and the Rust implementations speak **exactly** this protocol. The field
names below are normative: Go uses `json:"..."` struct tags and Rust uses
`#[serde(rename = "...")]` so that the bytes on the wire are identical. This is what
makes it possible to poke either cluster with `nc` and get the same answers, and it is
why the GUIDE only has to explain the protocol once.

## 1. Transport framing: newline-delimited JSON (NDJSON) over TCP

The simplest RPC framing that can possibly work:

1. The caller opens a TCP connection to the callee.
2. The caller writes **one JSON object on one line**, terminated by `\n`.
3. The callee writes **one JSON object on one line**, terminated by `\n`.
4. The connection is closed. One connection = one request + one response.

There is no request multiplexing, no request IDs, no binary framing, no
length prefixes. A real system (gRPC, etc.) keeps connections open and
multiplexes many in-flight requests with IDs — we trade that throughput away
for code you can read in five minutes and debug with `netcat`:

```console
$ echo '{"type":"GetStatus","from":"debug","body":{}}' | nc 127.0.0.1 21001
{"ok":true,"body":{"id":"n1","term":3,"role":"leader", ...}}
```

## 2. Request envelope

Every request is wrapped in an envelope so the receiving node can dispatch on
`type` and apply the simulated firewall on `from`:

```json
{"type": "<RpcName>", "from": "<senderId>", "body": { ...rpc-specific args... }}
```

- `type` — one of the RPC names in sections 4–6.
- `from` — the sender's node ID (`"n1"`, `"n2"`, ...) for node-to-node RPCs, or a
  client identity (e.g. `"client-repl"`, `"debug"`) for client/admin RPCs.
  **The firewall check:** if `from` is in the receiver's blocked-peers set, the
  receiver closes the connection without answering — exactly what a network
  partition looks like to the sender (a timeout).
- `body` — the RPC arguments object.

## 3. Response envelope

```json
{"ok": true,  "body": { ...rpc-specific reply... }}
{"ok": false, "error": "human readable message"}
```

`ok:false` means the RPC itself failed (unknown type, malformed JSON). Application
level outcomes such as "I am not the leader" are expressed *inside* `body`, because
they are valid protocol answers, not transport failures.

## 4. Raft-internal RPCs (node → node)

These are the three RPCs from the Raft paper (Figure 2 plus the
InstallSnapshot RPC of Section 7).

### 4.1 `RequestVote` — sent by candidates to gather votes (§5.2)

Args (`body`):

| field          | type   | meaning                                          |
|----------------|--------|--------------------------------------------------|
| `term`         | u64    | candidate's term                                 |
| `candidateId`  | string | candidate requesting the vote                    |
| `lastLogIndex` | u64    | index of candidate's last log entry (§5.4)       |
| `lastLogTerm`  | u64    | term of candidate's last log entry (§5.4)        |

Reply:

| field         | type | meaning                                        |
|---------------|------|------------------------------------------------|
| `term`        | u64  | receiver's currentTerm, for candidate to adopt |
| `voteGranted` | bool | true means candidate received the vote         |

### 4.2 `AppendEntries` — log replication and heartbeats (§5.3)

Args:

| field          | type       | meaning                                                  |
|----------------|------------|----------------------------------------------------------|
| `term`         | u64        | leader's term                                            |
| `leaderId`     | string     | so followers can redirect clients                        |
| `prevLogIndex` | u64        | index of the log entry immediately preceding the new ones|
| `prevLogTerm`  | u64        | term of the `prevLogIndex` entry                         |
| `entries`      | LogEntry[] | entries to store (empty for heartbeat)                   |
| `leaderCommit` | u64        | leader's commitIndex                                     |

Reply:

| field           | type   | meaning                                                            |
|-----------------|--------|--------------------------------------------------------------------|
| `term`          | u64    | receiver's currentTerm                                             |
| `success`       | bool   | true if follower contained entry matching prevLogIndex/prevLogTerm |
| `conflictIndex` | u64    | fast-backoff hint: first index of the conflicting term (or follower log length+1 when the follower's log is just too short) |
| `conflictTerm`  | u64    | fast-backoff hint: term of the conflicting entry, 0 if none        |

`conflictIndex`/`conflictTerm` implement the log-backtracking optimisation
sketched at the end of §5.3: instead of decrementing `nextIndex` one entry at a
time, the leader can skip an entire term's worth of conflicting entries per
round-trip.

### 4.3 `InstallSnapshot` — leader catches up a follower that is too far behind (§7)

Sent when the leader has already compacted away the log entries the follower
needs. We send the entire snapshot in a single message (our KV snapshots are
tiny); the paper's `offset`/`done` chunking fields are intentionally omitted —
see GUIDE.md for what production systems do.

Args:

| field               | type   | meaning                                              |
|---------------------|--------|------------------------------------------------------|
| `term`              | u64    | leader's term                                        |
| `leaderId`          | string | so follower can redirect clients                     |
| `lastIncludedIndex` | u64    | the snapshot replaces all entries up to this index   |
| `lastIncludedTerm`  | u64    | term of `lastIncludedIndex`                          |
| `config`            | map    | cluster config at the snapshot point (id → addr)     |
| `machine`           | object | serialized state machine (see §8 snapshot format)    |

Reply:

| field  | type | meaning                |
|--------|------|------------------------|
| `term` | u64  | receiver's currentTerm |

## 5. Client-facing RPC (client → any node)

### 5.1 `ClientRequest`

Args:

| field      | type   | meaning                                              |
|------------|--------|------------------------------------------------------|
| `op`       | string | `"put"`, `"get"`, or `"delete"`                      |
| `key`      | string | key to operate on                                    |
| `value`    | string | value (only for `put`)                               |
| `clientId` | string | stable client identity, for exactly-once dedup       |
| `seq`      | u64    | per-client monotonically increasing request number   |

Reply:

| field        | type   | meaning                                                     |
|--------------|--------|--------------------------------------------------------------|
| `status`     | string | `"ok"`, `"not_leader"`, or `"timeout"`                       |
| `value`      | string | result value for `get` (empty if key missing)                |
| `found`      | bool   | for `get`: whether the key existed                           |
| `leaderHint` | string | who this node believes is leader (may be empty)              |

Every operation — **including `get`** — is committed through the Raft log. That is
the simplest way to make reads linearizable (a `get` answered from a stale
leader's local map could return old data; see GUIDE.md for the ReadIndex
optimisation real systems use instead).

`clientId` + `seq` give *exactly-once* semantics: the state machine remembers the
last `seq` (and its reply) per client, so a retried command that was already
committed is not applied twice.

## 6. Admin RPCs (orchestrator / visualizer / human → node)

| type              | args                            | reply                                  |
|-------------------|---------------------------------|----------------------------------------|
| `GetStatus`       | `{}`                            | full node status, see below            |
| `SetBlockedPeers` | `{"peers": ["n2","n3"]}`        | `{"blocked": [...]}` (the new set)     |
| `AddServer`       | `{"id": "n4", "addr": "..."}`   | `{"status": "ok"\|"not_leader"\|...}`  |
| `RemoveServer`    | `{"id": "n2"}`                  | `{"status": "ok"\|"not_leader"\|...}`  |
| `ForceSnapshot`   | `{}`                            | `{"snapshotIndex": N}`                 |
| `Exit`            | `{}`                            | (process exits — simulated crash)      |

`GetStatus` reply:

```json
{
  "id": "n1", "addr": "127.0.0.1:21001",
  "term": 7, "role": "leader", "leaderHint": "n1", "votedFor": "n1",
  "commitIndex": 42, "lastApplied": 42,
  "logFirstIndex": 31, "logLastIndex": 45,
  "snapshotLastIndex": 30, "snapshotLastTerm": 5,
  "config": {"n1": "127.0.0.1:21001", "n2": "127.0.0.1:21002", "n3": "127.0.0.1:21003"},
  "blockedPeers": []
}
```

## 7. Log entries on the wire

```json
{"index": 12, "term": 3, "type": "command",
 "command": {"op": "put", "key": "x", "value": "5", "clientId": "client-repl", "seq": 4}}

{"index": 13, "term": 4, "type": "noop"}

{"index": 14, "term": 4, "type": "config",
 "config": {"n1": "127.0.0.1:21001", "n2": "127.0.0.1:21002"}}
```

- `index` is stored **inside** every entry. Redundant (it is derivable from the
  position in the log), but it eliminates the classic snapshot-offset
  off-by-one bugs and makes wire dumps self-describing.
- `noop` — appended by a leader the moment it wins an election, so it can
  commit something from its own term (the Figure 8 / §5.4.2 commit rule) and
  so membership changes become safe (§4 of the dissertation).
- `config` — a complete cluster membership map. The config takes effect on a
  node **as soon as the entry is appended** to its log, not when committed.

## 8. On-disk formats (not wire, but shared by both implementations)

`<data-dir>/raft-state.json` — Figure 2's persistent state, rewritten atomically
(write tmp file → fsync → rename → fsync dir) before every RPC reply that
mutated it:

```json
{"currentTerm": 7, "votedFor": "n2", "log": [ ...LogEntry... ]}
```

`<data-dir>/snapshot.json` — the compaction point plus everything needed to
rebuild the state machine and know the membership:

```json
{
  "lastIncludedIndex": 30, "lastIncludedTerm": 5,
  "config": {"n1": "127.0.0.1:21001", ...},
  "machine": {
    "kv": {"x": "5"},
    "dedup": {"client-repl": {"seq": 4, "status": "ok", "value": "", "found": false}}
  }
}
```

## 9. Trace events (node → visualizer), see also visualise/

When a node is started with `--trace-addr host:port` it opens one long-lived TCP
connection to the visualizer and streams NDJSON **events** (one per line, no
responses). This is the data feed for the debugger-like web UI: every event
carries the *source location that emitted it*, so the UI can highlight the
exact line of Go/Rust that just ran.

```json
{
  "ts": 1718180000123,
  "node": "n1",
  "addr": "127.0.0.1:21001",
  "event": "become_leader",
  "msg": "won election for term 7 with votes from [n1 n2]",
  "file": "go/raft/election.go",
  "line": 142,
  "func": "startElection",
  "lang": "go",
  "rpc": {"dir": "send", "peer": "n2", "type": "AppendEntries"},
  "state": {
    "term": 7, "role": "leader", "votedFor": "n1", "leaderHint": "n1",
    "commitIndex": 42, "lastApplied": 42,
    "logFirstIndex": 31, "logLastIndex": 45,
    "snapshotLastIndex": 30,
    "config": {"n1": "...", "n2": "...", "n3": "..."},
    "blockedPeers": [],
    "log": [{"index": 44, "term": 7, "type": "noop"}, ...],
    "electionInMs": -1,
    "match": {"n2": 45, "n3": 44},
    "next": {"n2": 46, "n3": 45},
    "kv": {"x": "5"}
  }
}
```

- `ts` — sender's wall clock, milliseconds since the Unix epoch.
- `file`/`line`/`func` — captured at the emit site (`runtime.Caller` in Go, the
  `file!()`/`line!()` macros in Rust). `file` is relative to the repository root.
- `rpc` — present only on RPC send/receive events.
- `state` — a full snapshot of the node's visible state *after* the event, and a
  tail of recent log entries (last ≤ 12) so the UI can draw each node's log.
  Extra debugger detail inside `state`:
  - `electionInMs` — milliseconds until this node's election timer fires
    (-1 on leaders); the UI draws it as a draining ring.
  - `match` / `next` — the leader's per-peer `matchIndex`/`nextIndex`
    bookkeeping (§5.3), present only on leaders.
  - `kv` — the applied key→value store (capped at 40 keys), so the UI can
    show that every node's state machine converges.

Event names used by both implementations:

`node_start`, `election_timeout`, `become_follower`, `become_candidate`,
`become_leader`, `vote_granted`, `vote_denied`, `rpc_send`, `rpc_recv`,
`rpc_dropped` (firewall), `append_ok`, `append_reject`, `log_append`,
`log_truncate`, `commit_advance`, `apply`, `persist`, `snapshot_taken`,
`snapshot_installed`, `config_change`, `client_request`, `step_down`.
