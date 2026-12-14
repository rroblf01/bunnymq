// Package cluster connects BunnyMQ nodes: an authenticated transport on the
// inter-node port (25672, like RabbitMQ's distribution port) carrying Raft
// messages, remote calls and ordered one-way messages.
package cluster

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/raft"
)

// DefaultPort is the inter-node port.
const DefaultPort = 25672

const (
	fRaft byte = iota + 1
	fCall
	fReply
	fCast
	fPing
)

const (
	magic        = "BMQ1"
	maxFrame     = 1 << 30
	handshakeTTL = 10 * time.Second
)

// Errors of the transport.
var (
	ErrUnreachable = errors.New("cluster: node unreachable")
	ErrClosed      = errors.New("cluster: transport closed")
	errAuth        = errors.New("cluster: authentication failed (the Erlang cookies differ)")
)

// RemoteError is an error returned by a remote handler.
type RemoteError struct{ Msg string }

func (e *RemoteError) Error() string { return e.Msg }

// Config configures a transport.
type Config struct {
	// Node is this node's name (rabbit@host) and Cookie the cluster's
	// shared secret.
	Node   string
	Cookie string
	// Listen is the address to accept on (":25672").
	Listen string
	// Resolve gives a node's address; by default the host of its name and
	// the port of Listen.
	Resolve func(node string) string
	// TLS, when set, encrypts the links (both directions).
	TLS *tls.Config
	// TickTime is the link heartbeat period's basis, as net_ticktime: a
	// link silent for TickTime is closed (60 s by default).
	TickTime time.Duration
	Logger   *slog.Logger
}

// Transport is a node's set of links to the other nodes.
type Transport struct {
	cfg    Config
	ln     net.Listener
	mu     sync.Mutex
	peers  map[string]*peer
	closed atomic.Bool
	done   chan struct{}

	handlersMu sync.RWMutex
	calls      map[string]func(from string, req []byte) ([]byte, error)
	casts      map[string]func(from string, payload []byte)
	onRaft     func(from, group string, m raft.Message)
	onPeer     []func(node string, up bool)

	incoming sync.WaitGroup
	conns    map[net.Conn]struct{}
}

// New creates a transport; Start listens.
func New(cfg Config) *Transport {
	if cfg.TickTime <= 0 {
		cfg.TickTime = 60 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Resolve == nil {
		port := fmt.Sprint(DefaultPort)
		if _, p, err := net.SplitHostPort(cfg.Listen); err == nil && p != "" && p != "0" {
			port = p
		}
		cfg.Resolve = func(node string) string {
			host := node
			if i := strings.IndexByte(node, '@'); i >= 0 {
				host = node[i+1:]
			}
			return net.JoinHostPort(host, port)
		}
	}
	return &Transport{cfg: cfg, peers: map[string]*peer{}, done: make(chan struct{}),
		calls: map[string]func(string, []byte) ([]byte, error){}, casts: map[string]func(string, []byte){},
		conns: map[net.Conn]struct{}{}}
}

// Node returns this node's name.
func (t *Transport) Node() string { return t.cfg.Node }

// Start listens for other nodes.
func (t *Transport) Start() error {
	ln, err := net.Listen("tcp", t.cfg.Listen)
	if err != nil {
		return err
	}
	if t.cfg.TLS != nil {
		ln = tls.NewListener(ln, t.cfg.TLS)
	}
	t.ln = ln
	go t.accept()
	return nil
}

// Addr returns the listening address.
func (t *Transport) Addr() net.Addr { return t.ln.Addr() }

// Close closes every link.
func (t *Transport) Close() {
	if !t.closed.CompareAndSwap(false, true) {
		return
	}
	close(t.done)
	if t.ln != nil {
		_ = t.ln.Close()
	}
	t.mu.Lock()
	peers := t.peers
	t.peers = map[string]*peer{}
	for c := range t.conns {
		_ = c.Close()
	}
	t.mu.Unlock()
	for _, p := range peers {
		p.close()
	}
	t.incoming.Wait()
}

// HandleCall registers the handler of a remote call.
func (t *Transport) HandleCall(method string, fn func(from string, req []byte) ([]byte, error)) {
	t.handlersMu.Lock()
	t.calls[method] = fn
	t.handlersMu.Unlock()
}

// HandleCast registers the handler of a one-way message. Casts from one
// node are handled one at a time, in the order sent.
func (t *Transport) HandleCast(method string, fn func(from string, payload []byte)) {
	t.handlersMu.Lock()
	t.casts[method] = fn
	t.handlersMu.Unlock()
}

// HandleRaft registers the receiver of Raft messages.
func (t *Transport) HandleRaft(fn func(from, group string, m raft.Message)) {
	t.handlersMu.Lock()
	t.onRaft = fn
	t.handlersMu.Unlock()
}

// OnPeer registers a function told when the link to a node goes up or down.
func (t *Transport) OnPeer(fn func(node string, up bool)) {
	t.handlersMu.Lock()
	t.onPeer = append(t.onPeer, fn)
	t.handlersMu.Unlock()
}

func (t *Transport) notifyPeer(node string, up bool) {
	t.handlersMu.RLock()
	fns := t.onPeer
	t.handlersMu.RUnlock()
	for _, fn := range fns {
		fn(node, up)
	}
}

// Connected reports whether the link to node is up.
func (t *Transport) Connected(node string) bool {
	t.mu.Lock()
	p := t.peers[node]
	t.mu.Unlock()
	return p != nil && p.up.Load()
}

// Connect starts linking to a node (links are otherwise made on first use).
func (t *Transport) Connect(node string) { t.peer(node) }

// Disconnect closes the link to a node, as when it leaves the cluster.
func (t *Transport) Disconnect(node string) {
	t.mu.Lock()
	p := t.peers[node]
	delete(t.peers, node)
	t.mu.Unlock()
	if p != nil {
		p.close()
	}
}

func (t *Transport) peer(node string) *peer {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed.Load() {
		return nil
	}
	p := t.peers[node]
	if p == nil {
		p = &peer{t: t, node: node, q: make(chan []byte, 1<<14), calls: map[uint64]chan reply{}, stop: make(chan struct{})}
		t.peers[node] = p
		go p.run()
	}
	return p
}

// SendRaft queues Raft messages for their nodes; it never blocks and drops
// messages for a node whose queue is full.
func (t *Transport) SendRaft(group string, msgs []raft.Message) {
	for _, m := range msgs {
		p := t.peer(m.To)
		if p == nil {
			return
		}
		b := frameHeader(fRaft)
		b = binary.AppendUvarint(b, uint64(len(group)))
		b = append(b, group...)
		b = raft.AppendMessage(b, m)
		p.offer(b)
	}
}

// Cast sends a one-way message, in order with the node's other casts. It
// blocks while the node's queue is full.
func (t *Transport) Cast(ctx context.Context, node, method string, payload []byte) error {
	p := t.peer(node)
	if p == nil {
		return ErrClosed
	}
	b := frameHeader(fCast)
	b = binary.AppendUvarint(b, uint64(len(method)))
	b = append(b, method...)
	b = append(b, payload...)
	return p.push(ctx, b)
}

// Call makes a remote call and waits for its reply.
func (t *Transport) Call(ctx context.Context, node, method string, req []byte) ([]byte, error) {
	if node == t.cfg.Node {
		t.handlersMu.RLock()
		fn := t.calls[method]
		t.handlersMu.RUnlock()
		if fn == nil {
			return nil, &RemoteError{"unknown call " + method}
		}
		return fn(node, req)
	}
	p := t.peer(node)
	if p == nil {
		return nil, ErrClosed
	}
	if !p.up.Load() {
		// Do not queue calls for a node that is down: fail fast, as an
		// rpc to a disconnected Erlang node does.
		select {
		case <-p.upCh():
		case <-time.After(min(time.Second, time.Until(deadline(ctx)))):
			return nil, ErrUnreachable
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	id := p.callID.Add(1)
	ch := make(chan reply, 1)
	p.mu.Lock()
	p.calls[id] = ch
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.calls, id)
		p.mu.Unlock()
	}()
	b := frameHeader(fCall)
	b = binary.AppendUvarint(b, id)
	b = binary.AppendUvarint(b, uint64(len(method)))
	b = append(b, method...)
	b = append(b, req...)
	if err := p.push(ctx, b); err != nil {
		return nil, err
	}
	select {
	case r := <-ch:
		return r.data, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func deadline(ctx context.Context) time.Time {
	if d, ok := ctx.Deadline(); ok {
		return d
	}
	return time.Now().Add(time.Hour)
}

func frameHeader(typ byte) []byte {
	b := make([]byte, 5, 64)
	b[4] = typ
	return b
}

func finishFrame(b []byte) []byte {
	binary.BigEndian.PutUint32(b, uint32(len(b)-4))
	return b
}

// ---- outgoing links ----------------------------------------------------------

type reply struct {
	data []byte
	err  error
}

// peer is the outgoing link to a node: this node's Raft messages, calls
// and casts go out on it, and the replies come back on it.
type peer struct {
	t      *Transport
	node   string
	q      chan []byte
	stop   chan struct{}
	once   sync.Once
	up     atomic.Bool
	callID atomic.Uint64

	mu     sync.Mutex
	calls  map[uint64]chan reply
	upWait chan struct{}
	conn   net.Conn
}

func (p *peer) upCh() chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.upWait == nil {
		p.upWait = make(chan struct{})
	}
	if p.up.Load() {
		close(p.upWait)
		ch := p.upWait
		p.upWait = nil
		return ch
	}
	return p.upWait
}

func (p *peer) offer(b []byte) {
	select {
	case p.q <- finishFrame(b):
	default:
	}
}

func (p *peer) push(ctx context.Context, b []byte) error {
	select {
	case p.q <- finishFrame(b):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.stop:
		return ErrClosed
	}
}

func (p *peer) close() {
	p.once.Do(func() { close(p.stop) })
	p.mu.Lock()
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.mu.Unlock()
}

func (p *peer) run() {
	backoff := 50 * time.Millisecond
	var pending []byte // a frame taken from the queue but not written
	refused := false
	for {
		select {
		case <-p.stop:
			p.failCalls(ErrClosed)
			return
		default:
		}
		conn, err := p.t.dial(p.node)
		if err != nil {
			if errors.Is(err, errAuth) && !refused {
				refused = true
				p.t.cfg.Logger.Error("Connection attempt to node rejected", "node", p.node, "error", err)
			} else {
				p.t.cfg.Logger.Debug("Cannot reach node", "node", p.node, "error", err)
			}
			select {
			case <-p.stop:
				p.failCalls(ErrClosed)
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 2*time.Second)
			continue
		}
		backoff, refused = 50*time.Millisecond, false
		p.mu.Lock()
		p.conn = conn
		p.up.Store(true)
		if p.upWait != nil {
			close(p.upWait)
			p.upWait = nil
		}
		p.mu.Unlock()
		p.t.notifyPeer(p.node, true)
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			p.read(conn)
		}()
		pending = p.write(conn, pending, readDone)
		_ = conn.Close()
		<-readDone
		p.mu.Lock()
		p.conn = nil
		p.up.Store(false)
		p.mu.Unlock()
		p.failCalls(ErrUnreachable)
		p.t.notifyPeer(p.node, false)
	}
}

// write sends queued frames until the link fails; it returns a frame it
// could not write.
func (p *peer) write(conn net.Conn, pending []byte, readDone chan struct{}) []byte {
	w := bufio.NewWriterSize(conn, 256<<10)
	tick := time.NewTicker(p.t.cfg.TickTime / 4)
	defer tick.Stop()
	ping := finishFrame(frameHeader(fPing))
	send := func(b []byte) bool {
		_ = conn.SetWriteDeadline(time.Now().Add(p.t.cfg.TickTime))
		_, err := w.Write(b)
		return err == nil
	}
	if pending != nil {
		if !send(pending) {
			return pending
		}
	}
	for {
		select {
		case b := <-p.q:
			if !send(b) {
				return b
			}
			// Batch what is queued before flushing.
			for drained := false; !drained; {
				select {
				case b := <-p.q:
					if !send(b) {
						return b
					}
				default:
					drained = true
				}
			}
			if w.Flush() != nil {
				return nil
			}
		case <-tick.C:
			if !send(ping) || w.Flush() != nil {
				return nil
			}
		case <-readDone:
			return nil
		case <-p.stop:
			_ = w.Flush()
			return nil
		}
	}
}

// read handles replies and pings coming back on the outgoing link.
func (p *peer) read(conn net.Conn) {
	r := bufio.NewReaderSize(conn, 256<<10)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(p.t.cfg.TickTime))
		typ, body, err := readFrame(r)
		if err != nil {
			return
		}
		if typ != fReply {
			continue
		}
		d := decoder{b: body}
		id := d.uvarint()
		isErr := d.byte()
		if d.err != nil {
			return
		}
		res := reply{data: d.b}
		if isErr == 1 {
			res = reply{err: &RemoteError{string(d.b)}}
		}
		p.mu.Lock()
		ch := p.calls[id]
		p.mu.Unlock()
		if ch != nil {
			ch <- res
		}
	}
}

func (p *peer) failCalls(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, ch := range p.calls {
		select {
		case ch <- reply{err: err}:
		default:
		}
		delete(p.calls, id)
	}
}

func readFrame(r *bufio.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:4])
	if n == 0 || n > maxFrame {
		return 0, nil, errors.New("cluster: bad frame size")
	}
	body := make([]byte, n-1)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, err
	}
	return hdr[4], body, nil
}

// ---- handshake ---------------------------------------------------------------

func (t *Transport) mac(parts ...string) []byte {
	h := hmac.New(sha256.New, []byte(t.cfg.Cookie))
	for _, p := range parts {
		_ = binary.Write(h, binary.BigEndian, uint32(len(p)))
		h.Write([]byte(p))
	}
	return h.Sum(nil)
}

func nonce() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return string(b)
}

func writeMsg(w io.Writer, parts ...string) error {
	var b []byte
	for _, p := range parts {
		b = binary.AppendUvarint(b, uint64(len(p)))
		b = append(b, p...)
	}
	_, err := w.Write(b)
	return err
}

func readMsg(r *bufio.Reader, n int) ([]string, error) {
	out := make([]string, n)
	for i := range out {
		l, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		if l > 4096 {
			return nil, errors.New("cluster: bad handshake")
		}
		b := make([]byte, l)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		out[i] = string(b)
	}
	return out, nil
}

// dial opens and authenticates the link to node: both sides prove they
// know the cookie without sending it.
func (t *Transport) dial(node string) (net.Conn, error) {
	d := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	var conn net.Conn
	var err error
	if t.cfg.TLS != nil {
		conn, err = tls.DialWithDialer(&d, "tcp", t.cfg.Resolve(node), t.cfg.TLS)
	} else {
		conn, err = d.Dial("tcp", t.cfg.Resolve(node))
	}
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(handshakeTTL))
	r := bufio.NewReader(conn)
	n1 := nonce()
	if err := writeMsg(conn, magic, t.cfg.Node, node, n1); err != nil {
		conn.Close()
		return nil, err
	}
	m, err := readMsg(r, 3)
	if err != nil {
		conn.Close()
		return nil, err
	}
	name, n2, mac := m[0], m[1], m[2]
	if name != node {
		conn.Close()
		return nil, fmt.Errorf("cluster: %s answered as %s", node, name)
	}
	if !hmac.Equal([]byte(mac), t.mac("accept", name, t.cfg.Node, n1, n2)) {
		conn.Close()
		return nil, errAuth
	}
	if err := writeMsg(conn, string(t.mac("dial", t.cfg.Node, name, n2, n1))); err != nil {
		conn.Close()
		return nil, err
	}
	ok, err := readMsg(r, 1)
	if err != nil || ok[0] != "ok" {
		conn.Close()
		if err == nil {
			err = errAuth
		}
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

// ---- incoming links ----------------------------------------------------------

func (t *Transport) accept() {
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			if t.closed.Load() {
				return
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
		t.mu.Lock()
		if t.closed.Load() {
			t.mu.Unlock()
			conn.Close()
			return
		}
		t.conns[conn] = struct{}{}
		t.incoming.Add(1)
		t.mu.Unlock()
		go func() {
			defer t.incoming.Done()
			defer func() {
				t.mu.Lock()
				delete(t.conns, conn)
				t.mu.Unlock()
				conn.Close()
			}()
			t.serve(conn)
		}()
	}
}

func (t *Transport) serve(conn net.Conn) {
	_ = conn.SetDeadline(time.Now().Add(handshakeTTL))
	r := bufio.NewReaderSize(conn, 256<<10)
	m, err := readMsg(r, 4)
	if err != nil || m[0] != magic {
		return
	}
	from, to, n1 := m[1], m[2], m[3]
	if to != t.cfg.Node {
		t.cfg.Logger.Warn("Connection attempt for another node name", "from", from, "for", to)
		return
	}
	n2 := nonce()
	if writeMsg(conn, t.cfg.Node, n2, string(t.mac("accept", t.cfg.Node, from, n1, n2))) != nil {
		return
	}
	mm, err := readMsg(r, 1)
	if err != nil {
		return
	}
	if !hmac.Equal([]byte(mm[0]), t.mac("dial", from, t.cfg.Node, n2, n1)) {
		// RabbitMQ logs the same for a node with another cookie.
		t.cfg.Logger.Error("Connection attempt from disallowed node", "node", from)
		_ = writeMsg(conn, "no")
		return
	}
	if writeMsg(conn, "ok") != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})
	// Make sure the reverse link exists, so this node can answer.
	t.peer(from)

	var wmu sync.Mutex
	w := bufio.NewWriterSize(conn, 64<<10)
	write := func(b []byte) {
		wmu.Lock()
		defer wmu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(t.cfg.TickTime))
		if _, err := w.Write(finishFrame(b)); err == nil {
			_ = w.Flush()
		}
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		tick := time.NewTicker(t.cfg.TickTime / 4)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				write(frameHeader(fPing))
			case <-stop:
				return
			}
		}
	}()
	for {
		_ = conn.SetReadDeadline(time.Now().Add(t.cfg.TickTime))
		typ, body, err := readFrame(r)
		if err != nil {
			return
		}
		switch typ {
		case fRaft:
			d := decoder{b: body}
			group := d.str()
			if d.err != nil {
				return
			}
			msg, err := raft.DecodeMessage(d.b)
			if err != nil {
				t.cfg.Logger.Warn("Bad Raft message", "from", from, "error", err)
				continue
			}
			t.handlersMu.RLock()
			fn := t.onRaft
			t.handlersMu.RUnlock()
			if fn != nil {
				fn(from, group, msg)
			}
		case fCast:
			d := decoder{b: body}
			method := d.str()
			if d.err != nil {
				return
			}
			t.handlersMu.RLock()
			fn := t.casts[method]
			t.handlersMu.RUnlock()
			if fn != nil {
				fn(from, d.b)
			}
		case fCall:
			d := decoder{b: body}
			id := d.uvarint()
			method := d.str()
			if d.err != nil {
				return
			}
			req := d.b
			t.handlersMu.RLock()
			fn := t.calls[method]
			t.handlersMu.RUnlock()
			go func() {
				var data []byte
				var err error
				if fn == nil {
					err = fmt.Errorf("unknown call %s", method)
				} else {
					data, err = fn(from, req)
				}
				b := frameHeader(fReply)
				b = binary.AppendUvarint(b, id)
				if err != nil {
					b = append(b, 1)
					b = append(b, err.Error()...)
				} else {
					b = append(b, 0)
					b = append(b, data...)
				}
				write(b)
			}()
		}
	}
}

// decoder reads uvarint-prefixed fields.
type decoder struct {
	b   []byte
	err error
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = errors.New("cluster: truncated frame")
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) byte() byte {
	if d.err != nil || len(d.b) == 0 {
		d.err = errors.New("cluster: truncated frame")
		return 0
	}
	c := d.b[0]
	d.b = d.b[1:]
	return c
}

func (d *decoder) str() string {
	n := d.uvarint()
	if d.err != nil || uint64(len(d.b)) < n {
		d.err = errors.New("cluster: truncated frame")
		return ""
	}
	s := string(d.b[:n])
	d.b = d.b[n:]
	return s
}
