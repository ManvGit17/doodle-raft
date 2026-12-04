// Command webcheck type-checks the browser UI and makes sure the committed
// bundle in web/dist matches the source. Without Node installed it skips,
// since the Go build only needs the committed bundle.
package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
)

func main() {
	npm := "npm"
	if runtime.GOOS == "windows" {
		npm = "npm.cmd"
	}
	if _, err := exec.LookPath(npm); err != nil {
		fmt.Println("webcheck: Node not installed, skipping UI checks")
		return
	}
	if _, err := os.Stat(filepath.Join("web", "node_modules")); err != nil {
		run(npm, "--prefix", "web", "ci", "--no-audit", "--no-fund")
	}
	run(npm, "--prefix", "web", "run", "typecheck")
	before := hashDir(filepath.Join("web", "dist"))
	run(npm, "--prefix", "web", "run", "build")
	if after := hashDir(filepath.Join("web", "dist")); !bytes.Equal(before, after) {
		fmt.Fprintln(os.Stderr, "webcheck: web/dist was out of date with web/src; it has been rebuilt, commit it")
		os.Exit(1)
	}
}

func run(name string, args ...string) {
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "webcheck: %s %v: %v\n", name, args, err)
		os.Exit(1)
	}
}

func hashDir(dir string) []byte {
	h := sha256.New()
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%s\x00", filepath.ToSlash(p))
		h.Write(b)
		return nil
	})
	return h.Sum(nil)
}
