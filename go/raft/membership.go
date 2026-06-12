// membership.go — cluster membership changes (dissertation chapter 4),
// single-server style: one AddServer or RemoveServer at a time.
//
// Why one at a time? Because any single-server change keeps the old and new
// majorities OVERLAPPING (e.g. 3-of-5 and 3-of-4 must share a node), so no
// moment exists where two disjoint majorities could elect two leaders. Move
// by more than one server and that guarantee evaporates — that is the case
// needing the paper's heavyweight joint-consensus machinery, which most real
// systems (and we) skip.
//
// Two safety guards, both REQUIRED (the second is the fix for the bug found
// in the original single-server algorithm in 2015):
//
//	guard a: the leader must have committed an entry in ITS OWN term (our
//	         no-op) before any config change. A new leader might otherwise
//	         build a config change on top of entries that later vanish.
//	guard b: the previous config entry must be COMMITTED before the next
//	         change starts. Two in-flight changes can otherwise recreate the
//	         disjoint-majority disaster that one-at-a-time was meant to kill.
//
// And the rule that surprises everyone: a config entry takes effect when
// APPENDED, not when committed. Waiting for commit would be circular — the
// new config is what defines the majority that commits it.
package raft

import "time"

// setConfigLocked makes an appended config entry the active configuration.
// Called from both the leader (proposeConfigChange) and followers
// (HandleAppendEntries) the moment the entry enters the log.
func (rf *Raft) setConfigLocked(e LogEntry) {
	rf.config = map[string]string{}
	for id, addr := range e.Config {
		rf.config[id] = addr
	}
	rf.configIndex = e.Index
	rf.trace("config_change", "config @"+itoa(e.Index)+" now active: "+cfgString(rf.config), nil)

	if rf.role == Leader {
		// New peers need replicators (and progress tracking) immediately —
		// the config entry itself must replicate to them.
		for peer := range rf.config {
			if peer == rf.id {
				continue
			}
			if _, ok := rf.nextIndex[peer]; !ok {
				rf.nextIndex[peer] = rf.log.lastIndex() + 1
				rf.matchIndex[peer] = 0
			}
			rf.startReplicatorLocked(peer)
		}
		// Removed peers: their replicators notice the config and exit on
		// their own (replication.go); no bookkeeping needed here.
		rf.triggerReplicationLocked()
		// The majority may have SHRUNK (server removed) — entries that were
		// one ack short may be committed under the new arithmetic right now.
		rf.maybeAdvanceCommitLocked()
	}
}

// recomputeConfigLocked rebuilds the active config after log truncation: the
// truncated suffix may have contained the very config entry we were using.
// Authority order: newest surviving config entry in the log, else the
// snapshot's config, else the bootstrap config (which snapshotConfig is
// initialized to).
func (rf *Raft) recomputeConfigLocked() {
	for i := len(rf.log.entries) - 1; i >= 0; i-- {
		if rf.log.entries[i].Type == EntryConfig {
			rf.setConfigLocked(rf.log.entries[i])
			return
		}
	}
	rf.config = map[string]string{}
	for id, addr := range rf.snapshotConfig {
		rf.config[id] = addr
	}
	// Anything at/below the snapshot boundary is committed by definition,
	// so this config is never "in flight" — guard b sees it as settled.
	rf.configIndex = rf.log.lastIncludedIndex
}

// AddServer / RemoveServer are the admin entry points (server.go routes the
// RPCs here). Both reduce to "propose a complete new membership map".

func (rf *Raft) AddServer(id, addr string) MembershipReply {
	return rf.proposeConfigChange(func(cfg map[string]string) (string, bool) {
		if existing, ok := cfg[id]; ok && existing == addr {
			return "server " + id + " already in cluster", false
		}
		cfg[id] = addr
		return "", true
	})
}

func (rf *Raft) RemoveServer(id string) MembershipReply {
	return rf.proposeConfigChange(func(cfg map[string]string) (string, bool) {
		if _, ok := cfg[id]; !ok {
			return "server " + id + " not in cluster", false
		}
		if len(cfg) == 1 {
			return "refusing to remove the last server", false
		}
		delete(cfg, id)
		return "", true
	})
}

// proposeConfigChange enforces the guards, appends the config entry, applies
// it immediately (append-time rule!), and waits for commitment under the NEW
// config's majority.
func (rf *Raft) proposeConfigChange(mutate func(map[string]string) (string, bool)) MembershipReply {
	rf.mu.Lock()
	if rf.role != Leader {
		hint := rf.leaderHint
		rf.mu.Unlock()
		return MembershipReply{Status: StatusNotLeader, LeaderHint: hint}
	}

	// ── guard a: an own-term entry must already be committed ──
	if rf.commitIndex < rf.noopIndex {
		rf.mu.Unlock()
		return MembershipReply{Status: "retry", Detail: "leader has not yet committed an entry in its term (guard a) — try again shortly"}
	}
	// ── guard b: at most one membership change in flight ──
	if rf.configIndex > rf.commitIndex {
		rf.mu.Unlock()
		return MembershipReply{Status: "in_progress", Detail: "previous membership change (config @" + itoa(rf.configIndex) + ") not yet committed (guard b)"}
	}

	// Build the COMPLETE new membership map (entries carry whole configs,
	// not diffs — a node must never have to replay history to know who is
	// in the cluster).
	newCfg := make(map[string]string, len(rf.config)+1)
	for k, v := range rf.config {
		newCfg[k] = v
	}
	if detail, ok := mutate(newCfg); !ok {
		rf.mu.Unlock()
		return MembershipReply{Status: "rejected", Detail: detail}
	}

	e := rf.log.append(LogEntry{Term: rf.currentTerm, Type: EntryConfig, Config: newCfg})
	rf.persistLocked()
	rf.setConfigLocked(e) // effective NOW, on us, before it ever replicates

	ch := make(chan MembershipReply, 1)
	rf.configWaiters[e.Index] = ch // resolved by the applier when e commits
	rf.triggerReplicationLocked()
	rf.maybeAdvanceCommitLocked()
	rf.mu.Unlock()

	select {
	case r := <-ch:
		return r
	case <-time.After(10 * time.Second):
		rf.mu.Lock()
		delete(rf.configWaiters, e.Index)
		rf.mu.Unlock()
		return MembershipReply{Status: StatusTimeout, Detail: "config entry @" + itoa(e.Index) + " did not commit in time"}
	}
}
