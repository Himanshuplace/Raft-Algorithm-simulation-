// raftctl — the cluster orchestrator: spawns raft-node processes and drives
// them, either interactively (repl) or through scripted stories (scenario).
//
//	raftctl repl --nodes 3
//	raftctl scenario leader-crash
//	raftctl scenario all
//
// Add --trace-addr 127.0.0.1:22000 (and run the visualizer) to watch
// everything in the web UI while you drive.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"

	"raftsim/orchestrator"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	mode := os.Args[1]

	fs := flag.NewFlagSet(mode, flag.ExitOnError)
	nodes := fs.Int("nodes", 3, "initial cluster size")
	basePort := fs.Int("base-port", 21000, "node ports are base+1, base+2, ...")
	dataDir := fs.String("data-dir", "./data", "root for per-node state dirs and logs")
	nodeBin := fs.String("node-bin", "", "path to raft-node binary (default: alongside raftctl, else built via 'go build')")
	traceAddr := fs.String("trace-addr", "", "visualizer trace sink, e.g. 127.0.0.1:22000")

	var scenarioName string
	switch mode {
	case "repl":
		fs.Parse(os.Args[2:])
	case "scenario":
		if len(os.Args) < 3 {
			fmt.Fprintf(os.Stderr, "usage: raftctl scenario <name|all> [flags]\nscenarios: %v\n", orchestrator.ScenarioNames)
			os.Exit(2)
		}
		scenarioName = os.Args[2]
		fs.Parse(os.Args[3:])
	default:
		usage()
	}

	bin, err := locateNodeBinary(*nodeBin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}

	newCluster := func(n int) *orchestrator.Cluster {
		c := orchestrator.NewCluster(bin, *dataDir, *basePort, *traceAddr)
		// Whatever happens — ctrl-C, panic, normal exit — no orphan children.
		// (Belt: this handler. Suspenders: Pdeathsig on each child.)
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		go func() {
			<-sig
			c.KillAll()
			os.Exit(130)
		}()
		if err := c.SpawnInitial(n); err != nil {
			fmt.Fprintln(os.Stderr, "spawn cluster:", err)
			c.KillAll()
			os.Exit(1)
		}
		return c
	}

	switch mode {
	case "repl":
		c := newCluster(*nodes)
		defer c.KillAll()
		orchestrator.RunREPL(c)

	case "scenario":
		names := []string{scenarioName}
		if scenarioName == "all" {
			names = orchestrator.ScenarioNames
		}
		for _, name := range names {
			fmt.Printf("\n══════════ SCENARIO: %s ══════════\n", name)
			// Each scenario dictates its own cluster size — its partition
			// arithmetic depends on it.
			c := newCluster(orchestrator.ScenarioNodes(name))
			err := orchestrator.RunScenario(c, name)
			c.KillAll()
			if err != nil {
				fmt.Fprintf(os.Stderr, "\nSCENARIO %s FAILED: %v\n", name, err)
				os.Exit(1)
			}
			fmt.Printf("\n══════════ SCENARIO %s PASSED ══════════\n", name)
		}
	}
}

// locateNodeBinary finds raft-node: explicit flag → next to our own binary →
// `go build` it into a temp location as a convenience for `go run` users.
func locateNodeBinary(flagValue string) (string, error) {
	if flagValue != "" {
		return flagValue, nil
	}
	if self, err := os.Executable(); err == nil {
		cand := filepath.Join(filepath.Dir(self), "raft-node")
		if _, err := os.Stat(cand); err == nil {
			return cand, nil
		}
	}
	// Fall back to building it (we are inside the module when run via go run).
	out := filepath.Join(os.TempDir(), fmt.Sprintf("raft-node-%d", os.Getpid()))
	cmd := exec.Command("go", "build", "-o", out, "raftsim/cmd/raft-node")
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("raft-node binary not found and go build failed: %w (use --node-bin)", err)
	}
	return out, nil
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  raftctl repl     [--nodes N] [--base-port P] [--data-dir DIR] [--trace-addr H:P]
  raftctl scenario <name|all> [same flags]

scenarios: leader-crash split-vote stale-leader log-divergence snapshot-catchup membership`)
	os.Exit(2)
}
