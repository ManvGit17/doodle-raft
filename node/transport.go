package node

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"

	"doodleraft/canvas"
	"doodleraft/chaos"
	"doodleraft/raft"
)

// The node-to-node protocol is gRPC with a JSON codec, so no protobuf
// compiler is needed. Raft messages flow on one client stream per peer;
// forwarded client requests are unary calls.

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
func (jsonCodec) Name() string                       { return "json" }

func init() { encoding.RegisterCodec(jsonCodec{}) }

const serviceName = "doodleraft.Raft"

type empty struct{}

type readIndexResp struct {
	Index uint64 `json:"index"`
}

// rpcHandler is what the gRPC service calls into.
type rpcHandler interface {
	receive(m raft.Message)
	submitLocal(ctx context.Context, c canvas.Command) (canvas.Result, error)
	readIndexLocal(ctx context.Context) (uint64, error)
	acceptingRPCs() bool
}

var serviceDesc = grpc.ServiceDesc{
	ServiceName: serviceName,
	HandlerType: (*rpcHandler)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "Submit", Handler: submitHandler},
		{MethodName: "ReadIndex", Handler: readIndexHandler},
	},
	Streams: []grpc.StreamDesc{
		{StreamName: "Messages", Handler: messagesHandler, ClientStreams: true},
	},
}

var errDown = status.Error(codes.Unavailable, "node is down")

func messagesHandler(srv any, stream grpc.ServerStream) error {
	h := srv.(rpcHandler)
	for {
		var m raft.Message
		if err := stream.RecvMsg(&m); err != nil {
			if errors.Is(err, io.EOF) {
				return stream.SendMsg(&empty{})
			}
			return err
		}
		if !h.acceptingRPCs() {
			return errDown
		}
		h.receive(m)
	}
}

func submitHandler(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	h := srv.(rpcHandler)
	var c canvas.Command
	if err := dec(&c); err != nil {
		return nil, err
	}
	if !h.acceptingRPCs() {
		return nil, errDown
	}
	res, err := h.submitLocal(ctx, c)
	if err != nil {
		return nil, toStatus(err)
	}
	return &res, nil
}

func readIndexHandler(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	h := srv.(rpcHandler)
	var e empty
	if err := dec(&e); err != nil {
		return nil, err
	}
	if !h.acceptingRPCs() {
		return nil, errDown
	}
	idx, err := h.readIndexLocal(ctx)
	if err != nil {
		return nil, toStatus(err)
	}
	return &readIndexResp{Index: idx}, nil
}

// Errors cross the wire as gRPC status codes and come back as the same
// sentinel errors, so callers can tell "retry elsewhere" from "rejected".
func toStatus(err error) error {
	switch {
	case errors.Is(err, ErrNotLeader):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ErrNoLeader), errors.Is(err, ErrLost), errors.Is(err, ErrDown):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	return status.Error(codes.Unknown, err.Error())
}

func fromStatus(err error) error {
	switch status.Code(err) {
	case codes.FailedPrecondition:
		return ErrNotLeader
	case codes.Unavailable:
		return ErrNoLeader
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	}
	return err
}

// transport sends Raft messages to peers through the chaos shim.
type transport struct {
	self   uint64
	peers  map[uint64]*peer
	shim   *chaos.Shim
	log    *slog.Logger
	closed atomic.Bool
	quit   chan struct{}
}

type peer struct {
	id   uint64
	addr string
	conn *grpc.ClientConn
	ch   chan raft.Message
	sent sync.Map // message type name -> *atomic.Uint64
	done chan struct{}
}

const peerQueue = 4096

func newTransport(self uint64, addrs map[uint64]string, shim *chaos.Shim, log *slog.Logger) (*transport, error) {
	t := &transport{self: self, peers: map[uint64]*peer{}, shim: shim, log: log, quit: make(chan struct{})}
	for id, addr := range addrs {
		if id == self {
			continue
		}
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.CallContentSubtype("json")),
		)
		if err != nil {
			return nil, err
		}
		p := &peer{id: id, addr: addr, conn: conn, ch: make(chan raft.Message, peerQueue), done: make(chan struct{})}
		t.peers[id] = p
		go t.run(p)
	}
	return t, nil
}

// send queues m for its peer. A full queue drops the message, which Raft
// tolerates: heartbeats resend what was lost.
func (t *transport) send(m raft.Message) {
	p := t.peers[m.To]
	if p == nil || t.closed.Load() {
		return
	}
	delays := t.shim.Decide(m.To)
	for _, d := range delays {
		if d == 0 {
			t.enqueue(p, m)
			continue
		}
		time.AfterFunc(d, func() { t.enqueue(p, m) })
	}
}

func (t *transport) enqueue(p *peer, m raft.Message) {
	if t.closed.Load() {
		return
	}
	select {
	case p.ch <- m:
		v, _ := p.sent.LoadOrStore(m.Type.String(), new(atomic.Uint64))
		v.(*atomic.Uint64).Add(1)
	default:
	}
}

var streamDesc = &grpc.StreamDesc{StreamName: "Messages", ClientStreams: true}

// run keeps one stream open to p and writes queued messages to it,
// reconnecting with a short backoff when the peer is unreachable.
func (t *transport) run(p *peer) {
	backoff := 20 * time.Millisecond
	for {
		ctx, cancel := context.WithCancel(context.Background())
		stream, err := p.conn.NewStream(ctx, streamDesc, "/"+serviceName+"/Messages")
		if err == nil {
			backoff = 20 * time.Millisecond
			err = t.pump(p, stream)
		}
		cancel()
		if t.closed.Load() {
			close(p.done)
			return
		}
		_ = err
		// Drop what queued up while the peer was away; it is stale.
		for len(p.ch) > 0 {
			<-p.ch
		}
		select {
		case <-time.After(backoff):
		case <-t.quit:
			close(p.done)
			return
		}
		backoff = min(backoff*2, 500*time.Millisecond)
	}
}

func (t *transport) pump(p *peer, stream grpc.ClientStream) error {
	for {
		select {
		case m := <-p.ch:
			if err := stream.SendMsg(&m); err != nil {
				return err
			}
		case <-t.quit:
			return nil
		}
	}
}

func (t *transport) counts() map[uint64]map[string]uint64 {
	out := map[uint64]map[string]uint64{}
	for id, p := range t.peers {
		c := map[string]uint64{}
		p.sent.Range(func(k, v any) bool {
			c[k.(string)] = v.(*atomic.Uint64).Load()
			return true
		})
		out[id] = c
	}
	return out
}

// call makes a unary RPC to a peer, unless the shim blocks that link.
func (t *transport) call(ctx context.Context, to uint64, method string, in, out any) error {
	p := t.peers[to]
	if p == nil {
		return ErrNoLeader
	}
	if !t.shim.Allowed(to) {
		return ErrNoLeader
	}
	if err := p.conn.Invoke(ctx, "/"+serviceName+"/"+method, in, out); err != nil {
		return fromStatus(err)
	}
	return nil
}

func (t *transport) close() {
	if t.closed.Swap(true) {
		return
	}
	close(t.quit)
	for _, p := range t.peers {
		p.conn.Close()
	}
}

func listen(addr string) (net.Listener, error) { return net.Listen("tcp", addr) }
