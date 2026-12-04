// Command composesmoke checks that `docker compose up` gives a working
// cluster: it starts the 3-node compose project, writes through one node,
// reads through another, kills the leader's container, writes again, brings
// the container back and checks it catches up. It tears everything down at
// the end (including volumes).
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"time"
)

const project = "doodle-raft-smoke"

var urls = []string{"http://localhost:8081", "http://localhost:8082", "http://localhost:8083"}

func main() {
	err := run()
	compose("down", "-v", "--remove-orphans")
	if err != nil {
		fmt.Fprintln(os.Stderr, "compose-smoke: FAIL:", err)
		os.Exit(1)
	}
	fmt.Println("compose-smoke: PASS")
}

func compose(args ...string) error {
	cmd := exec.Command("docker", append([]string{"compose", "-p", project}, args...)...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

type status struct {
	ID      uint64 `json:"id"`
	Role    string `json:"role"`
	Up      bool   `json:"up"`
	Applied uint64 `json:"applied"`
	Commit  uint64 `json:"commit"`
}

func getJSON(url string, v any) error {
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

func leader(skip uint64) (uint64, error) {
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		for i, u := range urls {
			if uint64(i+1) == skip {
				continue
			}
			var s status
			if getJSON(u+"/api/status", &s) == nil && s.Role == "leader" {
				return s.ID, nil
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	return 0, fmt.Errorf("no leader")
}

func write(via string, seq uint64, id string) error {
	body := fmt.Sprintf(`{"client":"smoke","seq":%d,"op":"stroke","stroke":{"id":%q,"color":"#ffffff","size":4,"points":[[0.1,0.1],[0.9,0.9]]}}`, seq, id)
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp, err := http.Post(via+"/api/op", "application/json", bytes.NewBufferString(body))
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("write %s via %s failed", id, via)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func readIDs(via string) ([]string, error) {
	var ids []string
	err := getJSON(via+"/api/canvas/ids", &ids)
	return ids, err
}

func run() error {
	if err := compose("up", "-d", "--build", "--wait"); err != nil {
		return fmt.Errorf("compose up: %w", err)
	}
	lead, err := leader(0)
	if err != nil {
		return err
	}
	fmt.Println("leader is node", lead)
	if err := write(urls[1], 1, "a"); err != nil {
		return err
	}
	if ids, err := readIDs(urls[2]); err != nil || !slices.Equal(ids, []string{"a"}) {
		return fmt.Errorf("read via node3: %v %v", ids, err)
	}

	victim := fmt.Sprintf("node%d", lead)
	fmt.Println("killing", victim)
	if err := compose("kill", victim); err != nil {
		return err
	}
	next, err := leader(lead)
	if err != nil {
		return err
	}
	fmt.Println("new leader is node", next)
	if err := write(urls[next-1], 2, "b"); err != nil {
		return err
	}
	if err := compose("start", victim); err != nil {
		return err
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ids, err := readIDs(urls[lead-1])
		if err == nil && slices.Equal(ids, []string{"a", "b"}) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("restarted %s did not catch up: %v %v", victim, ids, err)
		}
		time.Sleep(300 * time.Millisecond)
	}
	resp, err := http.Get(urls[0] + "/")
	if err != nil || resp.StatusCode != http.StatusOK {
		return fmt.Errorf("UI not served: %v", err)
	}
	resp.Body.Close()
	return nil
}
