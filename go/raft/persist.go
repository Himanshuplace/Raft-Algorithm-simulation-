// persist.go — durability for Figure 2's three persistent fields:
// currentTerm, votedFor, and the log.
//
// WHY exactly these three (and nothing else)? Each guards a promise a node
// must not forget across a crash:
//
//	votedFor    — "I voted for X in term T." Forget it, restart, vote for Y:
//	              term T now has two majorities ⇒ two leaders ⇒ split brain.
//	currentTerm — forget it and you might re-enter an old term and accept a
//	              deposed leader's writes, or vote twice (see above).
//	log         — an acked AppendEntries is a promise the entry is durable;
//	              commitment is justified by counting such promises. A node
//	              that forgets acked entries silently shrinks the majority.
//
// And why commitIndex is NOT persisted: it is derivable. After restart it
// rises again from the next leader's leaderCommit — safe, because anything
// committed is on a majority and a new leader (§5.4.1) must hold it.
//
// persistLocked is deliberately called UNDER rf.mu, BEFORE the RPC reply is
// sent. The ordering "durable, then acknowledge" is the entire point; doing
// I/O under a lock is the price of making the ordering obvious. (Real
// systems batch fsyncs and use an append-only WAL instead of rewriting one
// JSON file — see GUIDE.md for that discussion.)
package raft

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// persistentState is the on-disk schema of raft-state.json (protocol.md §8).
type persistentState struct {
	CurrentTerm uint64     `json:"currentTerm"`
	VotedFor    string     `json:"votedFor"`
	Log         []LogEntry `json:"log"`
}

func (rf *Raft) statePath() string { return filepath.Join(rf.dataDir, "raft-state.json") }

// persistLocked writes term+vote+log atomically. Crash-safety of the write
// itself comes from the tmp→fsync→rename dance in atomicWriteFile: a crash
// at ANY instant leaves either the complete old file or the complete new
// file — never a torn half-written one.
func (rf *Raft) persistLocked() {
	if rf.dead {
		return // a killed node makes no more promises (its disk may be gone)
	}
	st := persistentState{CurrentTerm: rf.currentTerm, VotedFor: rf.votedFor, Log: rf.log.entries}
	b, err := json.Marshal(&st)
	if err != nil {
		panic("persist: marshal failed: " + err.Error()) // can't happen with these types
	}
	if err := atomicWriteFile(rf.statePath(), b); err != nil {
		// A node that cannot persist cannot keep promises. Crashing is the
		// honest move — Raft tolerates crashed nodes, not lying ones.
		panic("persist: " + err.Error())
	}
}

// loadState restores term/vote/log on startup. Missing file = first boot.
func (rf *Raft) loadState() error {
	b, err := os.ReadFile(rf.statePath())
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st persistentState
	if err := json.Unmarshal(b, &st); err != nil {
		return err
	}
	rf.currentTerm = st.CurrentTerm
	rf.votedFor = st.VotedFor
	rf.log.entries = st.Log
	rf.trace("persist", "restored from disk: term="+itoa(st.CurrentTerm)+" votedFor="+orNone(st.VotedFor)+" entries="+itoa(uint64(len(st.Log))), nil)
	return nil
}

// atomicWriteFile is the classic crash-safe replace:
//
//	write tmp → fsync tmp → rename over target → fsync directory.
//
// rename(2) is atomic on POSIX; the directory fsync makes the rename itself
// durable (without it, a power cut can resurrect the old name).
func atomicWriteFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil { // data hits the platter (or its lie of one)
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil { // atomic swap
		return err
	}
	// fsync the directory so the rename survives power loss too.
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
