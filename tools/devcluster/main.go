// Command devcluster builds doodle-raft and runs an N-node cluster on this
// machine, one process per node, until Ctrl-C. No Docker needed.
//
//	go run ./tools/devcluster -n 3
//
// Node i listens for Raft on 7000+i and for HTTP on 8080+i, and keeps its
// data in .devcluster/n<N>/node<i> (a separate cluster per size, since
// membership is fixed). Open http://localhost:8081 to draw.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
)

func main() {
	n := flag.Int("n", 3, "number of nodes (3 or 5 make sense)")
	fresh := flag.Bool("fresh", false, "delete existing data first")
	flag.Parse()
	if err := run(*n, *fresh); err != nil {
		fmt.Fprintln(os.Stderr, "devcluster:", err)
		os.Exit(1)
	}
}

func run(n int, fresh bool) error {
	bin := filepath.Join("bin", "doodle-raft")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	build := exec.Command("go", "build", "-o", bin, "./cmd/doodle-raft")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		return fmt.Errorf("build: %w", err)
	}
	if fresh {
		if err := os.RemoveAll(".devcluster"); err != nil {
			return err
		}
	}
	var peers, control []string
	for i := 1; i <= n; i++ {
		peers = append(peers, fmt.Sprintf("%d=127.0.0.1:%d", i, 7000+i))
		control = append(control, fmt.Sprintf("%d=http://localhost:%d", i, 8080+i))
	}
	var procs []*exec.Cmd
	for i := 1; i <= n; i++ {
		cmd := exec.Command(bin,
			"-id", fmt.Sprint(i),
			"-peers", strings.Join(peers, ","),
			"-control", strings.Join(control, ","),
			"-raft-listen", fmt.Sprintf("127.0.0.1:%d", 7000+i),
			"-http-listen", fmt.Sprintf("127.0.0.1:%d", 8080+i),
			"-data", filepath.Join(".devcluster", fmt.Sprintf("n%d", n), fmt.Sprintf("node%d", i)),
		)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			stopAll(procs)
			return err
		}
		procs = append(procs, cmd)
	}
	fmt.Printf("\n  %d nodes running. Draw at http://localhost:8081 (any of 8081..%d works).\n  Ctrl-C to stop.\n\n", n, 8080+n)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	stopAll(procs)
	return nil
}

func stopAll(procs []*exec.Cmd) {
	for _, p := range procs {
		if p.Process != nil {
			_ = p.Process.Kill()
			_, _ = p.Process.Wait()
		}
	}
}
