// log.rs — the log abstraction that hides snapshot-offset arithmetic.
//
// THE problem this file solves: after a snapshot compacts the log prefix,
// "Raft index 31" might live at slice position 0. Every piece of Raft logic
// speaks Raft indices; only this file is allowed to translate them to slice
// positions. Funnel all log access through these methods and the classic
// off-by-one swamp dries up. Every method also cross-checks the `index` field
// stored inside each entry, so a translation bug panics loudly in tests
// instead of corrupting state silently.
//
// Mental model of the address space:
//
//   index:   1 .. lastIncludedIndex | lastIncludedIndex+1 .. lastIndex
//            (compacted into the    | (live in `entries`)
//             snapshot, gone)       |
//
// Index 0 is reserved: it is "the empty log", with term 0. A brand-new node
// has last_included_index=0 and an empty entries vector.
//
// Cross-language note: Go returns (term, ok) two-value tuples for the partial
// lookups; we return Option<u64>/Option<(...)> — same idea, just spelled the
// Rust way. Where Go panics on an internal index bug, we panic too: these are
// bug detectors, not error handling.

use crate::messages::{LogEntry, ENTRY_CONFIG};

// RaftLog owns the live suffix of the replicated log plus the metadata of the
// snapshot that replaced the compacted prefix.
#[derive(Default)]
pub struct RaftLog {
    // entries holds indices last_included_index+1 .. last_included_index+len(entries).
    pub entries: Vec<LogEntry>,

    // last_included_index/term describe the snapshot boundary: the last entry
    // that was folded into the snapshot. They are what AppendEntries
    // consistency checks consult when prevLogIndex falls exactly on the
    // boundary (the entry itself is gone but its term must still be known —
    // this is why Raft persists them with the snapshot).
    pub last_included_index: u64,
    pub last_included_term: u64,
}

impl RaftLog {
    pub fn new() -> RaftLog {
        RaftLog::default()
    }

    // first_index is the lowest index still present in entries (= boundary+1).
    // If the log is fully compacted this is last_index+1 — an empty live range.
    pub fn first_index(&self) -> u64 {
        self.last_included_index + 1
    }

    // last_index is the index of the newest entry, whether live or compacted.
    pub fn last_index(&self) -> u64 {
        self.last_included_index + self.entries.len() as u64
    }

    // last_term is the term of the newest entry (snapshot term if log is empty).
    // Candidates put this in RequestVote for the §5.4.1 up-to-date comparison.
    pub fn last_term(&self) -> u64 {
        match self.entries.last() {
            Some(e) => e.term,
            None => self.last_included_term,
        }
    }

    // pos translates a Raft index to a slice position. Callers must have checked
    // the index is in the live range; the panic is a bug detector, not error
    // handling.
    fn pos(&self, index: u64) -> usize {
        if index < self.first_index() || index > self.last_index() {
            panic!(
                "log: index {} outside live range [{},{}]",
                index,
                self.first_index(),
                self.last_index()
            );
        }
        let p = (index - self.first_index()) as usize;
        if self.entries[p].index != index {
            // self-check: the entry knows its own index
            panic!(
                "log: entry at pos {} says index {}, expected {}",
                p, self.entries[p].index, index
            );
        }
        p
    }

    // term_at returns the term of the entry at index, handling the two non-live
    // cases: the snapshot boundary itself (term is remembered in metadata) and
    // index 0 (the empty log, term 0).
    // None means the index was compacted away and its term is unknowable — the
    // caller (leader backoff logic) must fall back to InstallSnapshot.
    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.last_included_index {
            Some(self.last_included_term) // includes index 0 / term 0 for the empty log
        } else if index < self.last_included_index {
            None // compacted: gone forever
        } else if index > self.last_index() {
            None // not written yet
        } else {
            Some(self.entries[self.pos(index)].term)
        }
    }

    // entry_at returns a clone of the live entry at index.
    pub fn entry_at(&self, index: u64) -> LogEntry {
        self.entries[self.pos(index)].clone()
    }

    // slice_from returns clones of all live entries with index >= from.
    // It CLONES on purpose: the result is handed to threads that serialize it
    // over the network after the lock is released, and the underlying vector may
    // be truncated concurrently by a conflicting AppendEntries.
    pub fn slice_from(&self, from: u64) -> Vec<LogEntry> {
        if from > self.last_index() {
            return Vec::new();
        }
        self.entries[self.pos(from)..].to_vec()
    }

    // append adds one entry at last_index+1, stamping its index. This is the
    // ONLY way entries get index numbers, so they can never be wrong. Returns a
    // clone of the stamped entry (so the caller knows its index).
    pub fn append(&mut self, mut e: LogEntry) -> LogEntry {
        e.index = self.last_index() + 1;
        self.entries.push(e.clone());
        e
    }

    // truncate_from drops every entry with index >= from. Called by the
    // AppendEntries handler when the leader's log conflicts with ours (§5.3:
    // "delete the existing entry and all that follow it").
    pub fn truncate_from(&mut self, from: u64) {
        if from > self.last_index() {
            return; // nothing at or after `from`
        }
        let p = self.pos(from);
        self.entries.truncate(p);
    }

    // compact_to discards all live entries up to and including index, recording
    // the new snapshot boundary. Called after a snapshot has been safely written
    // to disk — the entries are only redundant once the snapshot is durable.
    pub fn compact_to(&mut self, index: u64, term: u64) {
        if index <= self.last_included_index {
            return; // already compacted past this point
        }
        if index < self.last_index() {
            // keep the suffix strictly after `index`
            self.entries = self.slice_from(index + 1);
        } else {
            self.entries = Vec::new();
        }
        self.last_included_index = index;
        self.last_included_term = term;
    }

    // reset_to_snapshot wipes the entire log and adopts a snapshot boundary —
    // used when InstallSnapshot replaces our state wholesale. (If our log already
    // contained the boundary entry with a matching term we could keep the suffix,
    // like compact_to; we take the paper's simple option and discard everything,
    // the leader will resend any suffix we lost.)
    pub fn reset_to_snapshot(&mut self, index: u64, term: u64) {
        self.entries = Vec::new();
        self.last_included_index = index;
        self.last_included_term = term;
    }

    // first_index_of_term scans for the first live entry of the given term — the
    // follower side of the conflictIndex/conflictTerm fast-backoff computation.
    // None if the term has no live entries.
    pub fn first_index_of_term(&self, term: u64) -> Option<u64> {
        for e in &self.entries {
            if e.term == term {
                return Some(e.index);
            }
        }
        None
    }

    // last_index_of_term scans backwards for the newest live entry of the given
    // term — the leader side of fast-backoff ("do I have anything from the
    // follower's conflicting term?").
    pub fn last_index_of_term(&self, term: u64) -> Option<u64> {
        for e in self.entries.iter().rev() {
            if e.term == term {
                return Some(e.index);
            }
        }
        None
    }

    // last_config_entry returns a clone of the newest live config entry, used by
    // recompute_config after a truncation. (Go inlines this scan in
    // recomputeConfigLocked; pulling it here keeps that function tidy.)
    pub fn last_config_entry(&self) -> Option<LogEntry> {
        for e in self.entries.iter().rev() {
            if e.typ == ENTRY_CONFIG {
                return Some(e.clone());
            }
        }
        None
    }
}
