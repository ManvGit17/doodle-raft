// Command race runs the test suite under the race detector inside the
// official Go Linux image. The race detector needs cgo and a 64-bit C
// toolchain, which many Windows machines lack; the container has both.
//
// It is a Go program rather than a shell line so that Git Bash on Windows
// does not rewrite the container paths in the docker arguments.
package main

import (
	"fmt"
	"os"
	"os/exec"
)

func main() {
	wd, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, "race:", err)
		os.Exit(1)
	}
	args := []string{"run", "--rm",
		"-v", wd + ":/src",
		// Keep the module and build caches between runs.
		"-v", "doodle-raft-gomod:/go/pkg/mod",
		"-v", "doodle-raft-gocache:/root/.cache/go-build",
		"-w", "/src",
		"golang:1.27",
		// -short skips the long linearizability run: under the race detector
		// the cluster is so slow that most writes time out, and checking that
		// history exhausts the container's memory. `make check` and
		// `make verify` run it at full speed.
		"go", "test", "-race", "-short", "-count=1", "-timeout", "30m", "./...",
	}
	cmd := exec.Command("docker", args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "race:", err)
		os.Exit(1)
	}
}
