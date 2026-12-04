// Package chaos is the fault-injection layer. Each node runs a Shim on its
// outgoing Raft traffic; the Controller computes rules for every node from
// high-level actions such as "partition", "isolate" or "slow link".
package chaos

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// Link is the fault rule for traffic from this node to one peer.
type Link struct {
	Blocked bool    `json:"blocked,omitempty"`
	Drop    float64 `json:"drop,omitempty"`    // probability a message is lost
	Dup     float64 `json:"dup,omitempty"`     // probability a message is sent twice
	DelayMs int     `json:"delayMs,omitempty"` // fixed delay
	// JitterMs adds a random extra delay, which also reorders messages.
	JitterMs int `json:"jitterMs,omitempty"`
}

// IsZero reports whether the link is healthy.
func (l Link) IsZero() bool { return l == Link{} }

// Rules maps peer id to the link rule for traffic towards it.
type Rules map[uint64]Link

// Shim decides the fate of each outgoing message. It is safe for
// concurrent use.
type Shim struct {
	mu    sync.Mutex
	rules Rules
	rng   *rand.Rand
}

// NewShim returns a shim with no faults.
func NewShim(seed uint64) *Shim {
	return &Shim{rules: Rules{}, rng: rand.New(rand.NewPCG(seed, 0xc4a05))}
}

// Set replaces all rules.
func (s *Shim) Set(r Rules) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules = Rules{}
	for peer, l := range r {
		if !l.IsZero() {
			s.rules[peer] = l
		}
	}
}

// Rules returns a copy of the current rules.
func (s *Shim) Rules() Rules {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := Rules{}
	for k, v := range s.rules {
		out[k] = v
	}
	return out
}

// Allowed reports whether traffic to peer is possible at all. Forwarded
// client requests use it: they are not dropped or delayed, only blocked.
func (s *Shim) Allowed(peer uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.rules[peer].Blocked
}

// Decide returns the delays at which to deliver copies of one message to
// peer. An empty result means the message is dropped.
func (s *Shim) Decide(peer uint64) []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.rules[peer]
	if !ok {
		return []time.Duration{0}
	}
	if l.Blocked || (l.Drop > 0 && s.rng.Float64() < l.Drop) {
		return nil
	}
	n := 1
	if l.Dup > 0 && s.rng.Float64() < l.Dup {
		n = 2
	}
	out := make([]time.Duration, n)
	for i := range out {
		d := time.Duration(l.DelayMs) * time.Millisecond
		if l.JitterMs > 0 {
			d += time.Duration(s.rng.IntN(l.JitterMs+1)) * time.Millisecond
		}
		out[i] = d
	}
	return out
}

// Action is a request to the controller.
type Action struct {
	Action string     `json:"action"`
	Node   uint64     `json:"node,omitempty"`
	From   uint64     `json:"from,omitempty"`
	To     uint64     `json:"to,omitempty"`
	Groups [][]uint64 `json:"groups,omitempty"`
	Link   Link       `json:"link,omitempty"`
	DownMs int        `json:"downMs,omitempty"`
}

// Plan turns an action into the full rule set for every node, starting
// from the current rules. Crash actions are not rule changes and are
// handled by the caller.
func Plan(nodes []uint64, current map[uint64]Rules, a Action) (map[uint64]Rules, error) {
	next := map[uint64]Rules{}
	for _, n := range nodes {
		next[n] = Rules{}
		for p, l := range current[n] {
			next[n][p] = l
		}
	}
	has := func(id uint64) bool { return slices.Contains(nodes, id) }
	set := func(from, to uint64, f func(*Link)) {
		l := next[from][to]
		f(&l)
		next[from][to] = l
	}
	switch a.Action {
	case "heal":
		for _, n := range nodes {
			next[n] = Rules{}
		}
	case "isolate":
		if !has(a.Node) {
			return nil, fmt.Errorf("chaos: unknown node %d", a.Node)
		}
		for _, o := range nodes {
			if o != a.Node {
				set(a.Node, o, func(l *Link) { l.Blocked = true })
				set(o, a.Node, func(l *Link) { l.Blocked = true })
			}
		}
	case "partition":
		group := map[uint64]int{}
		for gi, g := range a.Groups {
			for _, n := range g {
				if !has(n) {
					return nil, fmt.Errorf("chaos: unknown node %d", n)
				}
				group[n] = gi + 1
			}
		}
		for _, x := range nodes {
			for _, y := range nodes {
				if x != y && group[x] != group[y] {
					set(x, y, func(l *Link) { l.Blocked = true })
				}
			}
		}
	case "block": // one direction only: from -> to
		if !has(a.From) || !has(a.To) || a.From == a.To {
			return nil, fmt.Errorf("chaos: bad link %d->%d", a.From, a.To)
		}
		set(a.From, a.To, func(l *Link) { l.Blocked = true })
	case "link": // set drop/dup/delay on from -> to, both ways if both set
		if !has(a.From) || !has(a.To) || a.From == a.To {
			return nil, fmt.Errorf("chaos: bad link %d->%d", a.From, a.To)
		}
		next[a.From][a.To] = a.Link
		next[a.To][a.From] = a.Link
	default:
		return nil, fmt.Errorf("chaos: unknown action %q", a.Action)
	}
	for _, n := range nodes {
		for p, l := range next[n] {
			if l.IsZero() {
				delete(next[n], p)
			}
		}
	}
	return next, nil
}
