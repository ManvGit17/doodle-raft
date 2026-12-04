package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"doodleraft/canvas"
	"doodleraft/chaos"
	"doodleraft/web"
)

// wsMessage is every message on the browser WebSocket.
type wsMessage struct {
	Type   string            `json:"type"` // hello, reset, event, ack (server); op (client)
	Node   uint64            `json:"node,omitempty"`
	URLs   map[uint64]string `json:"urls,omitempty"`
	Index  uint64            `json:"index,omitempty"`
	View   *canvas.View      `json:"view,omitempty"`
	Stale  bool              `json:"stale,omitempty"`
	Event  *canvas.Event     `json:"event,omitempty"`
	Cmd    *canvas.Command   `json:"cmd,omitempty"`
	Seq    uint64            `json:"seq,omitempty"`
	OK     bool              `json:"ok,omitempty"`
	Err    string            `json:"err,omitempty"`
	Retry  bool              `json:"retry,omitempty"`
	Result *canvas.Result    `json:"result,omitempty"`
}

// hub fans applied events out to connected browsers.
type hub struct {
	mu      sync.Mutex
	clients map[*wsClient]struct{}
}

type wsClient struct {
	out  chan wsMessage
	conn *websocket.Conn
	once sync.Once
}

func (c *wsClient) close(reason string) {
	c.once.Do(func() { _ = c.conn.Close(websocket.StatusGoingAway, reason) })
}

func newHub() *hub { return &hub{clients: map[*wsClient]struct{}{}} }

func (h *hub) add(c *wsClient) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *hub) remove(c *wsClient) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
}

func (h *hub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// broadcast never blocks the Raft loop: a browser that cannot keep up is
// disconnected and will reconnect with a fresh copy of the canvas.
func (h *hub) broadcast(m wsMessage) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		select {
		case c.out <- m:
		default:
			delete(h.clients, c)
			go c.close("too slow")
		}
	}
}

func (h *hub) closeAll() {
	h.mu.Lock()
	cs := h.clients
	h.clients = map[*wsClient]struct{}{}
	h.mu.Unlock()
	for c := range cs {
		c.close("node down")
	}
}

func (n *Node) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", n.handleWS)
	mux.HandleFunc("GET /api/status", n.handleStatus)
	mux.HandleFunc("GET /api/cluster", n.handleCluster)
	mux.HandleFunc("GET /api/canvas", n.handleCanvas)
	mux.HandleFunc("GET /api/canvas/ids", n.handleCanvasIDs)
	mux.HandleFunc("POST /api/op", n.handleOp)
	mux.HandleFunc("POST /api/chaos", n.handleChaos)
	mux.HandleFunc("PUT /internal/links", n.handleSetLinks)
	mux.HandleFunc("POST /internal/crash", n.handleCrash)
	static, _ := fs.Sub(web.Dist, "dist")
	mux.Handle("GET /", http.FileServerFS(static))
	return cors(mux)
}

// cors lets a page served by one node talk to the others, which is how a
// browser fails over when its node dies.
func cors(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

type apiError struct {
	Error string `json:"error"`
	Retry bool   `json:"retry,omitempty"`
}

// retryable errors mean "the outcome is unknown or nothing happened; try
// again with the same sequence number".
func retryable(err error) bool {
	return errors.Is(err, ErrNoLeader) || errors.Is(err, ErrLost) || errors.Is(err, ErrDown) ||
		errors.Is(err, ErrNotLeader) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

func writeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, canvas.ErrInvalid):
		writeJSON(w, http.StatusBadRequest, apiError{Error: err.Error()})
	case retryable(err):
		writeJSON(w, http.StatusServiceUnavailable, apiError{Error: err.Error(), Retry: true})
	default:
		writeJSON(w, http.StatusInternalServerError, apiError{Error: err.Error()})
	}
}

func (n *Node) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, n.LocalStatus())
}

// ClusterStatus is every node's status as seen from this node.
type ClusterStatus struct {
	Self  uint64   `json:"self"`
	Nodes []Status `json:"nodes"`
}

var peerClient = &http.Client{Timeout: 400 * time.Millisecond}

func (n *Node) peerStatus(ctx context.Context, id uint64) Status {
	if id == n.cfg.ID {
		return n.LocalStatus()
	}
	s := Status{PublicURL: n.cfg.PublicURLs[id]}
	s.ID, s.Role = id, "unreachable"
	base, ok := n.cfg.ControlPeers[id]
	if !ok {
		return s
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/status", nil)
	resp, err := peerClient.Do(req)
	if err != nil {
		return s
	}
	defer resp.Body.Close()
	var got Status
	if json.NewDecoder(resp.Body).Decode(&got) != nil {
		return s
	}
	return got
}

// Cluster gathers every node's status in parallel.
func (n *Node) Cluster(ctx context.Context) ClusterStatus {
	out := ClusterStatus{Self: n.cfg.ID, Nodes: make([]Status, len(n.ids))}
	var wg sync.WaitGroup
	for i, id := range n.ids {
		wg.Go(func() { out.Nodes[i] = n.peerStatus(ctx, id) })
	}
	wg.Wait()
	return out
}

func (n *Node) handleCluster(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, n.Cluster(r.Context()))
}

func (n *Node) handleCanvas(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("local") == "1" {
		rep := n.current()
		if rep == nil {
			writeErr(w, ErrDown)
			return
		}
		writeJSON(w, http.StatusOK, rep.localView())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	v, err := n.Read(ctx)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

func (n *Node) handleCanvasIDs(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	ids, err := n.ReadIDs(ctx)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ids)
}

func (n *Node) handleOp(w http.ResponseWriter, r *http.Request) {
	var c canvas.Command
	if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
		writeJSON(w, http.StatusBadRequest, apiError{Error: "bad json"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	res, err := n.Submit(ctx, c)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// handleChaos is the chaos controller. Any node can run it: it reads every
// node's current link rules, plans the change, and pushes the new rules.
// Control traffic is plain HTTP and is never subject to the shim.
func (n *Node) handleChaos(w http.ResponseWriter, r *http.Request) {
	var a chaos.Action
	if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
		writeJSON(w, http.StatusBadRequest, apiError{Error: "bad json"})
		return
	}
	if err := n.Chaos(r.Context(), a); err != nil {
		writeJSON(w, http.StatusBadRequest, apiError{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, n.Cluster(r.Context()))
}

// Chaos applies a chaos action across the cluster.
func (n *Node) Chaos(ctx context.Context, a chaos.Action) error {
	if a.Action == "crash" {
		down := a.DownMs
		if down <= 0 {
			down = 3000
		}
		return n.post(ctx, a.Node, "/internal/crash", map[string]int{"downMs": down}, http.MethodPost)
	}
	current := map[uint64]chaos.Rules{}
	cl := n.Cluster(ctx)
	for _, s := range cl.Nodes {
		current[s.ID] = s.Links
	}
	next, err := chaos.Plan(n.ids, current, a)
	if err != nil {
		return err
	}
	var errs []error
	for _, id := range n.ids {
		if err := n.post(ctx, id, "/internal/links", next[id], http.MethodPut); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (n *Node) post(ctx context.Context, id uint64, path string, body any, method string) error {
	b, _ := json.Marshal(body)
	if id == n.cfg.ID {
		switch path {
		case "/internal/links":
			var rules chaos.Rules
			_ = json.Unmarshal(b, &rules)
			n.shim.Set(rules)
		case "/internal/crash":
			var req struct{ DownMs int }
			_ = json.Unmarshal(b, &req)
			go n.Crash(time.Duration(req.DownMs) * time.Millisecond)
		}
		return nil
	}
	base, ok := n.cfg.ControlPeers[id]
	if !ok {
		return errors.New("unknown node")
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	resp, err := peerClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

func (n *Node) handleSetLinks(w http.ResponseWriter, r *http.Request) {
	var rules chaos.Rules
	if err := json.NewDecoder(r.Body).Decode(&rules); err != nil {
		writeJSON(w, http.StatusBadRequest, apiError{Error: "bad json"})
		return
	}
	n.shim.Set(rules)
	w.WriteHeader(http.StatusNoContent)
}

func (n *Node) handleCrash(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DownMs int `json:"downMs"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	go n.Crash(time.Duration(max(req.DownMs, 100)) * time.Millisecond)
	w.WriteHeader(http.StatusAccepted)
}

// handleWS serves one browser. On connect it sends the whole canvas
// (a linearizable read where possible, so a late joiner sees every
// acknowledged stroke), then streams applied events and answers ops.
func (n *Node) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	conn.SetReadLimit(1 << 20)
	c := &wsClient{out: make(chan wsMessage, 2048), conn: conn}
	n.hub.add(c) // subscribe before reading the canvas so nothing is missed
	defer n.hub.remove(c)
	defer c.close("bye")

	ctx := r.Context()
	view, stale, err := n.initialView(ctx)
	if err != nil {
		return
	}
	hello := wsMessage{Type: "hello", Node: n.cfg.ID, URLs: n.cfg.PublicURLs}
	if wsjson.Write(ctx, conn, hello) != nil {
		return
	}
	if wsjson.Write(ctx, conn, wsMessage{Type: "reset", Index: view.Index, View: &view, Stale: stale}) != nil {
		return
	}

	go n.wsReader(ctx, c)
	since := view.Index
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-c.out:
			if m.Type == "event" && m.Index <= since {
				continue // already in the initial view
			}
			if m.Type == "reset" {
				since = m.Index
			}
			wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := wsjson.Write(wctx, conn, m)
			cancel()
			if err != nil {
				return
			}
		}
	}
}

func (n *Node) initialView(ctx context.Context) (canvas.View, bool, error) {
	rctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	v, err := n.Read(rctx)
	if err == nil {
		return v, false, nil
	}
	// No majority reachable: show what this node has, marked stale.
	rep := n.current()
	if rep == nil {
		return canvas.View{}, false, ErrDown
	}
	return rep.localView(), true, nil
}

func (n *Node) wsReader(ctx context.Context, c *wsClient) {
	defer c.close("reader done")
	for {
		var m wsMessage
		if err := wsjson.Read(ctx, c.conn, &m); err != nil {
			return
		}
		if m.Type != "op" || m.Cmd == nil {
			continue
		}
		cmd := *m.Cmd
		go func() {
			octx, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			res, err := n.Submit(octx, cmd)
			ack := wsMessage{Type: "ack", Seq: cmd.Seq, OK: err == nil && res.Err == ""}
			switch {
			case err != nil:
				ack.Err, ack.Retry = err.Error(), retryable(err)
			case res.Err != "":
				ack.Err = res.Err
			}
			if err == nil {
				ack.Result = &res
			}
			select {
			case c.out <- ack:
			case <-ctx.Done():
			}
		}()
	}
}
