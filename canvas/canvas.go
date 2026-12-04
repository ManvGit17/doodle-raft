// Package canvas is the replicated state machine behind the drawing board.
//
// Every node applies the same committed log to its own State, so any node
// can serve the canvas. Commands carry a client id and sequence number;
// a retried command is recognised and applied exactly once.
package canvas

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
)

// Limits keep one client from growing the state without bound.
const (
	MaxPointsPerSegment = 512
	MaxPointsPerStroke  = 20000
	MaxSessions         = 4096
	MaxIDLen            = 64
	MinSize, MaxSize    = 1, 120
)

// Point is a position on the canvas in [0,1]x[0,1], so screens of any
// size draw the same picture.
type Point [2]float32

// Stroke is one continuous line. A stroke arrives in segments while the
// user is still drawing; segments with the same ID extend it.
type Stroke struct {
	ID     string  `json:"id"`
	Color  string  `json:"color"`
	Size   float32 `json:"size"`
	Erase  bool    `json:"erase,omitempty"`
	Points []Point `json:"points"`
}

// Op names a command.
type Op string

const (
	OpStroke Op = "stroke"
	OpClear  Op = "clear"
)

// Command is what clients propose and what the log stores.
type Command struct {
	Client string  `json:"client"`
	Seq    uint64  `json:"seq"`
	Op     Op      `json:"op"`
	Stroke *Stroke `json:"stroke,omitempty"`
}

// Result is the outcome of applying a command.
type Result struct {
	Index uint64 `json:"index"`
	// Dup is set when the command had already been applied; Index is then
	// the index of the original application.
	Dup bool   `json:"dup,omitempty"`
	Err string `json:"err,omitempty"`
}

// Event is what changed, for pushing to connected browsers.
type Event struct {
	Index  uint64  `json:"index"`
	Op     Op      `json:"op"`
	Stroke *Stroke `json:"stroke,omitempty"`
}

type session struct {
	Seq       uint64 `json:"seq"`
	Result    Result `json:"result"`
	LastIndex uint64 `json:"last"`
}

// State is the canvas plus client sessions.
type State struct {
	Index    uint64              `json:"index"`
	Strokes  []*Stroke           `json:"strokes"`
	Sessions map[string]*session `json:"sessions"`
	Clears   uint64              `json:"clears"`

	byID map[string]*Stroke
}

// New returns an empty canvas.
func New() *State {
	return &State{Sessions: map[string]*session{}, byID: map[string]*Stroke{}}
}

var colorRE = regexp.MustCompile(`^#[0-9a-fA-F]{6}$`)

// ErrInvalid wraps every validation failure.
var ErrInvalid = errors.New("invalid command")

// Validate checks a command before it is proposed. Apply checks again,
// because the log is the authority, not the client.
func (c *Command) Validate() error {
	if c.Client == "" || len(c.Client) > MaxIDLen || c.Seq == 0 {
		return fmt.Errorf("%w: client id and seq are required", ErrInvalid)
	}
	switch c.Op {
	case OpClear:
		return nil
	case OpStroke:
		s := c.Stroke
		if s == nil || s.ID == "" || len(s.ID) > MaxIDLen {
			return fmt.Errorf("%w: stroke needs an id", ErrInvalid)
		}
		if !colorRE.MatchString(s.Color) {
			return fmt.Errorf("%w: colour must be #rrggbb", ErrInvalid)
		}
		if s.Size < MinSize || s.Size > MaxSize {
			return fmt.Errorf("%w: size out of range", ErrInvalid)
		}
		if len(s.Points) == 0 || len(s.Points) > MaxPointsPerSegment {
			return fmt.Errorf("%w: 1 to %d points per segment", ErrInvalid, MaxPointsPerSegment)
		}
		for _, p := range s.Points {
			if p[0] < 0 || p[0] > 1 || p[1] < 0 || p[1] > 1 {
				return fmt.Errorf("%w: point outside the canvas", ErrInvalid)
			}
		}
		return nil
	}
	return fmt.Errorf("%w: unknown op %q", ErrInvalid, c.Op)
}

// Apply applies the command stored at log index. It is deterministic: the
// same log gives the same State on every node. ev is nil when nothing on
// the canvas changed (a duplicate or a rejected command).
func (st *State) Apply(index uint64, data []byte) (res Result, ev *Event) {
	st.Index = index
	var c Command
	if err := json.Unmarshal(data, &c); err != nil {
		return Result{Index: index, Err: "malformed command"}, nil
	}
	sess := st.Sessions[c.Client]
	if sess != nil && c.Seq <= sess.Seq {
		// Already applied: a retry after a timeout or a leader change.
		// Answer with the original result instead of applying it again.
		r := sess.Result
		if c.Seq < sess.Seq {
			r = Result{Index: sess.Result.Index}
		}
		r.Dup = true
		return r, nil
	}
	res = Result{Index: index}
	if err := c.Validate(); err != nil {
		res.Err = err.Error()
	} else {
		ev = st.apply(index, &c, &res)
	}
	if c.Client != "" {
		if sess == nil {
			sess = &session{}
			st.Sessions[c.Client] = sess
			st.evictSessions()
		}
		sess.Seq, sess.Result, sess.LastIndex = c.Seq, res, index
	}
	return res, ev
}

func (st *State) apply(index uint64, c *Command, res *Result) *Event {
	switch c.Op {
	case OpClear:
		st.Strokes = nil
		st.byID = map[string]*Stroke{}
		st.Clears++
		return &Event{Index: index, Op: OpClear}
	case OpStroke:
		seg := c.Stroke
		if s, ok := st.byID[seg.ID]; ok {
			if len(s.Points)+len(seg.Points) > MaxPointsPerStroke {
				res.Err = "stroke too long"
				return nil
			}
			s.Points = append(s.Points, seg.Points...)
		} else {
			s := &Stroke{ID: seg.ID, Color: seg.Color, Size: seg.Size, Erase: seg.Erase, Points: append([]Point(nil), seg.Points...)}
			st.Strokes = append(st.Strokes, s)
			st.byID[s.ID] = s
		}
		return &Event{Index: index, Op: OpStroke, Stroke: seg}
	}
	return nil
}

// evictSessions drops the least recently used sessions past MaxSessions.
// It depends only on the log, so every node evicts the same ones.
func (st *State) evictSessions() {
	if len(st.Sessions) <= MaxSessions {
		return
	}
	type kv struct {
		id   string
		last uint64
	}
	all := make([]kv, 0, len(st.Sessions))
	for id, s := range st.Sessions {
		all = append(all, kv{id, s.LastIndex})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].last != all[j].last {
			return all[i].last < all[j].last
		}
		return all[i].id < all[j].id
	})
	for _, e := range all[:len(all)-MaxSessions] {
		delete(st.Sessions, e.id)
	}
}

// Snapshot serialises the whole state.
func (st *State) Snapshot() []byte {
	b, err := json.Marshal(st)
	if err != nil {
		panic(err) // only plain data; cannot fail
	}
	return b
}

// Restore rebuilds a State from Snapshot output.
func Restore(b []byte) (*State, error) {
	st := New()
	if len(b) == 0 {
		return st, nil
	}
	if err := json.Unmarshal(b, st); err != nil {
		return nil, err
	}
	if st.Sessions == nil {
		st.Sessions = map[string]*session{}
	}
	for _, s := range st.Strokes {
		st.byID[s.ID] = s
	}
	return st, nil
}

// View is a read-only copy of the canvas for clients.
type View struct {
	Index   uint64    `json:"index"`
	Strokes []*Stroke `json:"strokes"`
}

// View copies the drawable part of the state.
func (st *State) View() View {
	v := View{Index: st.Index, Strokes: make([]*Stroke, len(st.Strokes))}
	for i, s := range st.Strokes {
		c := *s
		c.Points = append([]Point(nil), s.Points...)
		v.Strokes[i] = &c
	}
	return v
}

// StrokeIDs lists stroke ids in canvas order, for linearizability checks.
func (st *State) StrokeIDs() []string {
	out := make([]string, len(st.Strokes))
	for i, s := range st.Strokes {
		out[i] = s.ID
	}
	return out
}
