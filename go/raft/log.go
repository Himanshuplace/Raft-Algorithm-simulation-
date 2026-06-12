// log.go — the log abstraction that hides snapshot-offset arithmetic.
//
// THE problem this file solves: after a snapshot compacts the log prefix,
// "Raft index 31" might live at slice position 0. Every piece of Raft logic
// speaks Raft indices; only this file is allowed to translate them to slice
// positions. Funnel all log access through these methods and the classic
// off-by-one swamp dries up. Every method also cross-checks the Index field
// stored inside each entry, so a translation bug panics loudly in tests
// instead of corrupting state silently.
//
// Mental model of the address space:
//
//	index:   1 .. lastIncludedIndex | lastIncludedIndex+1 .. lastIndex
//	         (compacted into the    | (live in `entries`)
//	          snapshot, gone)       |
//
// Index 0 is reserved: it is "the empty log", with term 0. A brand-new node
// has lastIncludedIndex=0 and an empty entries slice.
package raft

import "fmt"

// raftLog owns the live suffix of the replicated log plus the metadata of the
// snapshot that replaced the compacted prefix.
type raftLog struct {
	// entries holds indices lastIncludedIndex+1 .. lastIncludedIndex+len(entries).
	entries []LogEntry

	// lastIncludedIndex/Term describe the snapshot boundary: the last entry
	// that was folded into the snapshot. They are what AppendEntries
	// consistency checks consult when prevLogIndex falls exactly on the
	// boundary (the entry itself is gone but its term must still be known —
	// this is why Raft persists them with the snapshot).
	lastIncludedIndex uint64
	lastIncludedTerm  uint64
}

// firstIndex is the lowest index still present in entries (= boundary+1).
// If the log is fully compacted this is lastIndex+1 — an empty live range.
func (l *raftLog) firstIndex() uint64 { return l.lastIncludedIndex + 1 }

// lastIndex is the index of the newest entry, whether live or compacted.
func (l *raftLog) lastIndex() uint64 {
	return l.lastIncludedIndex + uint64(len(l.entries))
}

// lastTerm is the term of the newest entry (snapshot term if log is empty).
// Candidates put this in RequestVote for the §5.4.1 up-to-date comparison.
func (l *raftLog) lastTerm() uint64 {
	if len(l.entries) == 0 {
		return l.lastIncludedTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// pos translates a Raft index to a slice position. Callers must have checked
// the index is in the live range; the panic is a bug detector, not error
// handling.
func (l *raftLog) pos(index uint64) int {
	if index < l.firstIndex() || index > l.lastIndex() {
		panic(fmt.Sprintf("log: index %d outside live range [%d,%d]", index, l.firstIndex(), l.lastIndex()))
	}
	p := int(index - l.firstIndex())
	if l.entries[p].Index != index { // self-check: the entry knows its own index
		panic(fmt.Sprintf("log: entry at pos %d says index %d, expected %d", p, l.entries[p].Index, index))
	}
	return p
}

// termAt returns the term of the entry at index, handling the two non-live
// cases: the snapshot boundary itself (term is remembered in metadata) and
// index 0 (the empty log, term 0).
// ok=false means the index was compacted away and its term is unknowable —
// the caller (leader backoff logic) must fall back to InstallSnapshot.
func (l *raftLog) termAt(index uint64) (term uint64, ok bool) {
	switch {
	case index == l.lastIncludedIndex:
		return l.lastIncludedTerm, true // includes index 0 / term 0 for the empty log
	case index < l.lastIncludedIndex:
		return 0, false // compacted: gone forever
	case index > l.lastIndex():
		return 0, false // not written yet
	default:
		return l.entries[l.pos(index)].Term, true
	}
}

// entryAt returns a copy of the live entry at index.
func (l *raftLog) entryAt(index uint64) LogEntry { return l.entries[l.pos(index)] }

// sliceFrom returns copies of all live entries with index >= from.
// It COPIES on purpose: the result is handed to goroutines that serialize it
// over the network after the lock is released, and the underlying array may
// be truncated concurrently by a conflicting AppendEntries.
func (l *raftLog) sliceFrom(from uint64) []LogEntry {
	if from > l.lastIndex() {
		return nil
	}
	src := l.entries[l.pos(from):]
	out := make([]LogEntry, len(src))
	copy(out, src)
	return out
}

// append adds one entry at lastIndex+1, stamping its Index. This is the ONLY
// way entries get index numbers, so they can never be wrong.
func (l *raftLog) append(e LogEntry) LogEntry {
	e.Index = l.lastIndex() + 1
	l.entries = append(l.entries, e)
	return e
}

// truncateFrom drops every entry with index >= from. Called by the
// AppendEntries handler when the leader's log conflicts with ours (§5.3:
// "delete the existing entry and all that follow it").
func (l *raftLog) truncateFrom(from uint64) {
	if from > l.lastIndex() {
		return // nothing at or after `from`
	}
	l.entries = l.entries[:l.pos(from)]
}

// compactTo discards all live entries up to and including index, recording
// the new snapshot boundary. Called after a snapshot has been safely written
// to disk — the entries are only redundant once the snapshot is durable.
func (l *raftLog) compactTo(index, term uint64) {
	if index <= l.lastIncludedIndex {
		return // already compacted past this point
	}
	if index < l.lastIndex() {
		// keep the suffix strictly after `index`
		l.entries = l.sliceFrom(index + 1)
	} else {
		l.entries = nil
	}
	l.lastIncludedIndex = index
	l.lastIncludedTerm = term
}

// resetToSnapshot wipes the entire log and adopts a snapshot boundary — used
// when InstallSnapshot replaces our state wholesale. (If our log already
// contained the boundary entry with a matching term we could keep the suffix,
// like compactTo; we take the paper's simple option and discard everything,
// the leader will resend any suffix we lost.)
func (l *raftLog) resetToSnapshot(index, term uint64) {
	l.entries = nil
	l.lastIncludedIndex = index
	l.lastIncludedTerm = term
}

// firstIndexOfTerm scans for the first live entry of the given term — the
// follower side of the conflictIndex/conflictTerm fast-backoff computation.
// ok=false if the term has no live entries.
func (l *raftLog) firstIndexOfTerm(term uint64) (uint64, bool) {
	for _, e := range l.entries {
		if e.Term == term {
			return e.Index, true
		}
	}
	return 0, false
}

// lastIndexOfTerm scans backwards for the newest live entry of the given term
// — the leader side of fast-backoff ("do I have anything from the follower's
// conflicting term?").
func (l *raftLog) lastIndexOfTerm(term uint64) (uint64, bool) {
	for i := len(l.entries) - 1; i >= 0; i-- {
		if l.entries[i].Term == term {
			return l.entries[i].Index, true
		}
	}
	return 0, false
}
