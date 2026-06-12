// repl.go — the interactive control room.
//
// Type `status` after each thing you do and watch the consequences ripple:
// kill the leader and see the term climb; partition the cluster and watch
// the minority stall; heal it and watch the divergent logs get repaired.
// Each node's full narration is in data/<id>.log (`tail -f` it live).
package orchestrator

import (
	"bufio"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"raftsim/raft"
)

const replHelp = `commands:
  status                      cluster table: role, term, commit, log, snapshot, blocks
  submit <key>=<value>        replicate a put through the leader
  get <key>                   linearizable read (goes through the log)
  del <key>                   delete a key
  kill <id>                   SIGKILL a node (power cord yank), e.g. kill n2
  restart <id>                restart a killed node from its disk state
  partition <g1> | <g2> ...   e.g. "partition n1,n2 | n3,n4,n5" (firewall both ways)
  heal                        remove all partitions
  add-server [id]             spawn a fresh node and admit it to the cluster
  remove-server <id>          evict a node from the cluster (then kill it)
  snapshot <id>               force log compaction on a node
  sleep <ms>                  pause (useful when pasting command sequences)
  help                        this text
  quit                        kill everything and exit`

// RunREPL drives the loop until quit/EOF. Returns on user exit; the caller
// is responsible for KillAll (also wired to signals in main.go).
func RunREPL(c *Cluster) {
	fmt.Println("raft REPL — `help` for commands. Node logs: " + c.DataRoot + "/<id>.log")
	printStatus(c)

	sc := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("raft> ")
		if !sc.Scan() {
			return // EOF (ctrl-D / piped input ended)
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		cmd, rest := fields[0], strings.TrimSpace(strings.TrimPrefix(line, fields[0]))

		switch cmd {
		case "help":
			fmt.Println(replHelp)

		case "status":
			printStatus(c)

		case "submit":
			k, v, ok := strings.Cut(rest, "=")
			if !ok {
				fmt.Println("usage: submit key=value")
				continue
			}
			start := time.Now()
			if _, err := c.ClientRequest("put", strings.TrimSpace(k), strings.TrimSpace(v)); err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Printf("committed %s=%s in %v\n", k, v, time.Since(start).Round(time.Millisecond))
			}

		case "get":
			reply, err := c.ClientRequest("get", rest, "")
			switch {
			case err != nil:
				fmt.Println("error:", err)
			case !reply.Found:
				fmt.Printf("%s = (not set)\n", rest)
			default:
				fmt.Printf("%s = %s\n", rest, reply.Value)
			}

		case "del":
			if _, err := c.ClientRequest("delete", rest, ""); err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Println("deleted", rest)
			}

		case "kill":
			if err := c.KillNode(rest); err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Println("killed", rest, "— watch the re-election with `status`")
			}

		case "restart":
			if err := c.StartNode(rest); err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Println("restarted", rest, "from", c.Nodes[rest].DataDir)
			}

		case "partition":
			groups := [][]string{}
			for _, part := range strings.Split(rest, "|") {
				g := []string{}
				for _, id := range strings.Split(part, ",") {
					if id = strings.TrimSpace(id); id != "" {
						g = append(g, id)
					}
				}
				if len(g) > 0 {
					groups = append(groups, g)
				}
			}
			if len(groups) < 2 {
				fmt.Println("usage: partition n1,n2 | n3,n4,n5")
				continue
			}
			if err := c.Partition(groups); err != nil {
				fmt.Println("warning:", err)
			}
			fmt.Println("partitioned. The side without a majority can no longer commit (or elect).")

		case "heal":
			if err := c.Heal(); err != nil {
				fmt.Println("warning:", err)
			}
			fmt.Println("healed. Watch divergent logs get repaired (`status`, node logs).")

		case "add-server":
			id := rest
			if id == "" { // pick the next free n<K>
				for k := 1; ; k++ {
					cand := fmt.Sprintf("n%d", k)
					if _, exists := c.Nodes[cand]; !exists {
						id = cand
						break
					}
				}
			}
			fmt.Printf("spawning %s and asking the leader to admit it...\n", id)
			reply, err := c.AddServer(id)
			if err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Printf("add-server %s: %s %s\n", id, reply.Status, reply.Detail)
			}

		case "remove-server":
			reply, err := c.RemoveServer(rest)
			if err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Printf("remove-server %s: %s %s\n", rest, reply.Status, reply.Detail)
			}

		case "snapshot":
			idx, err := c.ForceSnapshot(rest)
			if err != nil {
				fmt.Println("error:", err)
			} else {
				fmt.Printf("%s compacted through index %d\n", rest, idx)
			}

		case "sleep":
			if ms, err := strconv.Atoi(rest); err == nil {
				time.Sleep(time.Duration(ms) * time.Millisecond)
			}

		case "quit", "exit":
			c.KillAll()
			return

		default:
			fmt.Printf("unknown command %q — `help` lists them\n", cmd)
		}
	}
}

// printStatus renders the cluster table — the REPL's main instrument.
func printStatus(c *Cluster) {
	fmt.Printf("%-4s %-9s %-5s %-7s %-7s %-11s %-9s %-8s %s\n",
		"id", "role", "term", "commit", "applied", "log", "snapshot", "leader", "blocked")
	ids := c.IDs()
	sort.Strings(ids)
	for _, id := range ids {
		if !c.Running(id) {
			fmt.Printf("%-4s %-9s (process down)\n", id, "DEAD")
			continue
		}
		st, err := c.Status(id)
		if err != nil {
			fmt.Printf("%-4s %-9s (%v)\n", id, "??", err)
			continue
		}
		role := st.Role
		if role == raft.Leader {
			role = "LEADER" // make the one that matters pop
		}
		fmt.Printf("%-4s %-9s %-5d %-7d %-7d [%d,%d]%-*s @%-8d %-8s %s\n",
			st.ID, role, st.Term, st.CommitIndex, st.LastApplied,
			st.LogFirstIndex, st.LogLastIndex,
			11-len(fmt.Sprintf("[%d,%d]", st.LogFirstIndex, st.LogLastIndex)), "",
			st.SnapshotLastIndex, st.LeaderHint, strings.Join(st.BlockedPeers, ","))
	}
}
