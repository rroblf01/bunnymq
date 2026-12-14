// Package amqp10 implements an AMQP 1.0 server backed by the BunnyMQ core,
// following RabbitMQ 4's native AMQP 1.0 support: v2 addresses, the
// /management node, outcomes, flow control and message conversion.
package amqp10

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
)

// RabbitMQVersion is the RabbitMQ version advertised to AMQP 1.0 clients:
// RabbitMQ's AMQP 1.0 client libraries refuse servers whose product is not
// RabbitMQ 4 or later.
const RabbitMQVersion = "4.3.8"

// Limits and defaults, as in RabbitMQ 4.3.
const (
	maxLinkCredit     = 170
	maxIncomingWindow = 400
	mgmtLinkCredit    = 8
	channelMax        = 63
	handleMax         = 255
	idleTimeout       = 30 * time.Second
	minMaxFrame       = 512
)

// Server serves AMQP 1.0 connections.
type Server struct {
	Broker   *broker.Broker
	VHost    string
	Version  string
	Log      *slog.Logger
	MaxFrame uint32
	// PermitV1Addresses is deprecated_features.permit.amqp_address_v1.
	PermitV1Addresses bool
	// AnonymousUser and AnonymousPass are the credentials of SASL
	// ANONYMOUS; an empty user disables the mechanism.
	AnonymousUser string
	AnonymousPass string
	// Heartbeat is the heartbeat setting in seconds (60 when zero), reported
	// as the timeout of connection events, as RabbitMQ does.
	Heartbeat uint16
}

func (s *Server) heartbeat() uint16 {
	if s.Heartbeat == 0 {
		return 60
	}
	return s.Heartbeat
}

func (s *Server) maxFrame() uint32 {
	if s.MaxFrame == 0 {
		return 131072
	}
	if s.MaxFrame < minMaxFrame {
		return minMaxFrame
	}
	return s.MaxFrame
}

// Serve handles one AMQP 1.0 connection. The protocol header is read from br.
func (s *Server) Serve(nc net.Conn, br *bufio.Reader) {
	c := &conn{
		srv: s, nc: nc, br: br,
		bw:           bufio.NewWriterSize(nc, 32<<10),
		sessions:     make(map[uint16]*session),
		maxFrame:     s.maxFrame(),
		peerMaxFrame: minMaxFrame,
		throttle:     broker.NewConnThrottle(),
		done:         make(chan struct{}),
		pendSig:      make(chan struct{}, 1),
	}
	_ = nc.SetDeadline(time.Now().Add(15 * time.Second))
	header := make([]byte, 8)
	if _, err := io.ReadFull(br, header); err != nil {
		nc.Close()
		return
	}
	switch string(header) {
	case ProtocolHeader:
		// RabbitMQ requires SASL: a client that skips it is refused with
		// the SASL header.
		_ = c.writeRaw([]byte(SASLHeader))
		nc.Close()
		return
	case SASLHeader:
		if !c.sasl() {
			nc.Close()
			return
		}
		if _, err := io.ReadFull(br, header); err != nil || string(header) != ProtocolHeader {
			nc.Close()
			return
		}
		if err := c.writeRaw([]byte(ProtocolHeader)); err != nil {
			nc.Close()
			return
		}
	default:
		_ = c.writeRaw([]byte(SASLHeader))
		nc.Close()
		return
	}
	c.readLoop()
}

type conn struct {
	srv *Server
	nc  net.Conn
	br  *bufio.Reader
	bw  *bufio.Writer

	writeMu sync.Mutex
	closed  atomic.Bool
	done    chan struct{}

	connID       uint64
	container    string
	user         string
	vhost        string
	v            *broker.VHost
	opened       bool
	maxFrame     uint32 // the largest frame we accept
	peerMaxFrame uint32 // the largest frame the client accepts

	sessions map[uint16]*session // reader goroutine only
	throttle *broker.ConnThrottle

	// For events: the pid naming the connection, the SASL mechanism and
	// what the client's open asked for.
	pid            string
	mechanism      string
	connectedAt    time.Time
	clientMaxFrame uint32
	channelMaxEff  uint16
	clientProps    map[string]any

	// Dispositions of publishes waiting for the disk.
	pendMu  sync.Mutex
	pending []*pubOutcome
	pendSig chan struct{}
}

// amqpError is an AMQP 1.0 error.
type amqpError struct {
	cond string
	desc string
}

func (e *amqpError) Error() string { return e.cond + ": " + e.desc }

func (e *amqpError) value() any {
	return described{Desc: uint64(0x1d), Value: []any{symbol(e.cond), e.desc}}
}

func newError(cond, format string, args ...any) *amqpError {
	return &amqpError{cond: cond, desc: fmt.Sprintf(format, args...)}
}

// Error conditions.
const (
	condNotFound          = "amqp:not-found"
	condInvalidField      = "amqp:invalid-field"
	condInternalError     = "amqp:internal-error"
	condPreconditionFail  = "amqp:precondition-failed"
	condUnauthorized      = "amqp:unauthorized-access"
	condResourceLimit     = "amqp:resource-limit-exceeded"
	condResourceDeleted   = "amqp:resource-deleted"
	condResourceLocked    = "amqp:resource-locked"
	condNotImplemented    = "amqp:not-implemented"
	condDecodeError       = "amqp:decode-error"
	condFramingError      = "amqp:connection:framing-error"
	condUnattachedHandle  = "amqp:session:unattached-handle"
	condHandleInUse       = "amqp:session:handle-in-use"
	condTransferLimit     = "amqp:link:transfer-limit-exceeded"
	condConnectionForced  = "amqp:connection:forced"
	condMessageSizeExceed = "amqp:link:message-size-exceeded"
)

func (c *conn) writeRaw(b []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return errors.New("amqp10: closed")
	}
	if _, err := c.bw.Write(b); err != nil {
		return err
	}
	return c.bw.Flush()
}

func (c *conn) send(typ byte, channel uint16, desc uint64, fields []any, payload []byte) error {
	return c.writeRaw(encodeFrame(typ, channel, desc, trimList(fields), payload))
}

func (c *conn) sasl() bool {
	if err := c.writeRaw([]byte(SASLHeader)); err != nil {
		return false
	}
	mechanisms := []string{"PLAIN", "AMQPLAIN"}
	if c.srv.AnonymousUser != "" {
		mechanisms = append(mechanisms, "ANONYMOUS")
	}
	if c.send(FrameSASL, 0, perfSASLMechanisms, []any{mechanisms}, nil) != nil {
		return false
	}
	f, err := readFrame(c.br, minMaxFrame*16)
	if err != nil || f.Empty || f.Desc != perfSASLInit {
		return false
	}
	mech := asString(field(f.Fields, 0))
	resp, _ := field(f.Fields, 1).([]byte)
	var user, pass string
	switch mech {
	case "PLAIN":
		parts := bytes.Split(resp, []byte{0})
		if len(parts) != 3 {
			_ = c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(1)}, nil)
			return false
		}
		user, pass = string(parts[1]), string(parts[2])
	case "AMQPLAIN":
		r := amqp.NewReader(resp)
		table := r.Table()
		if r.Err() != nil || table == nil {
			_ = c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(1)}, nil)
			return false
		}
		user, _ = table["LOGIN"].(string)
		pass, _ = table["PASSWORD"].(string)
	case "ANONYMOUS":
		if c.srv.AnonymousUser == "" {
			_ = c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(1)}, nil)
			return false
		}
		user, pass = c.srv.AnonymousUser, c.srv.AnonymousPass
	default:
		_ = c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(1)}, nil)
		return false
	}
	name, ok := "", false
	c.mechanism = mech
	if user != "" {
		name, ok = c.srv.Broker.Auth().Login(auth.LoginRequest{Username: user, Password: pass, Remote: c.nc.RemoteAddr()})
		c.emitAuthentication(ok, user)
	}
	if !ok {
		_ = c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(1)}, nil)
		return false
	}
	c.user = name
	return c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(0)}, nil) == nil
}

func (c *conn) readLoop() {
	defer c.close()
	for {
		_ = c.nc.SetReadDeadline(time.Now().Add(2 * idleTimeout))
		f, err := readFrame(c.br, c.maxFrame)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				c.closeWith(newError("amqp:resource-limit-exceeded", "no frame received in %d ms", 2*idleTimeout.Milliseconds()))
			} else if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && !c.closed.Load() {
				c.closeWith(newError(condFramingError, "%v", err))
			}
			return
		}
		if f.Empty || f.Type != FrameAMQP {
			continue
		}
		if !c.opened && f.Desc != perfOpen {
			c.closeWith(newError(condFramingError, "expected open"))
			return
		}
		if !c.handle(f) {
			return
		}
	}
}

// handle processes one frame; it returns false once the connection is done.
func (c *conn) handle(f *frame) bool {
	switch f.Desc {
	case perfOpen:
		return c.handleOpen(f)
	case perfClose:
		_ = c.send(FrameAMQP, 0, perfClose, nil, nil)
		return false
	case perfBegin:
		return c.handleBegin(f)
	}
	s := c.sessions[f.Channel]
	if s == nil {
		c.closeWith(newError("amqp:connection:framing-error", "unknown channel %d", f.Channel))
		return false
	}
	if s.ending {
		// The session ended with an error: wait for the client's end.
		if f.Desc == perfEnd {
			delete(c.sessions, f.Channel)
		}
		return true
	}
	var err *amqpError
	switch f.Desc {
	case perfAttach:
		err = s.handleAttach(f)
	case perfFlow:
		err = s.handleFlow(f)
	case perfTransfer:
		err = s.handleTransfer(f)
		if err == nil && !c.throttle.Wait(c.srv.Broker.Alarms()) {
			return false
		}
	case perfDisposition:
		err = s.handleDisposition(f)
	case perfDetach:
		err = s.handleDetach(f)
	case perfEnd:
		s.teardown()
		_ = c.send(FrameAMQP, f.Channel, perfEnd, nil, nil)
		delete(c.sessions, f.Channel)
	}
	if err != nil {
		s.endWith(err)
	}
	return !c.closed.Load()
}

func (c *conn) handleOpen(f *frame) bool {
	if c.opened {
		c.closeWith(newError("amqp:illegal-state", "duplicate open"))
		return false
	}
	c.opened = true
	container := asString(field(f.Fields, 0))
	c.container = container
	if mf := asUint(field(f.Fields, 2)); field(f.Fields, 2) != nil && mf >= minMaxFrame {
		c.peerMaxFrame = mf
	} else if field(f.Fields, 2) == nil {
		c.peerMaxFrame = 0xffffffff
	}
	if c.peerMaxFrame > 16<<20 {
		c.peerMaxFrame = 16 << 20
	}
	peerIdle := asUint(field(f.Fields, 4))
	c.clientMaxFrame = 0xffffffff
	if field(f.Fields, 2) != nil {
		c.clientMaxFrame = asUint(field(f.Fields, 2))
	}
	c.channelMaxEff = channelMax
	if v := field(f.Fields, 3); v != nil && asUint(v) < channelMax {
		c.channelMaxEff = uint16(asUint(v))
	}
	c.clientProps, _ = field(f.Fields, 9).(map[string]any)

	vhost := c.srv.VHost
	if vhost == "" {
		vhost = "/"
	}
	if host := asString(field(f.Fields, 1)); strings.HasPrefix(host, "vhost:") {
		vhost = strings.TrimPrefix(host, "vhost:")
	}
	c.sendOpen()
	v, ok := c.srv.Broker.VHost(vhost)
	if !ok {
		c.closeWith(newError(condNotFound, "vhost '%s' does not exist", vhost))
		return false
	}
	if !c.srv.Broker.Auth().HasVHostFrom(c.user, vhost, c.nc.RemoteAddr(), nil) {
		c.closeWith(newError("amqp:not-allowed", "access to vhost '%s' refused for user '%s'", vhost, c.user))
		return false
	}
	c.v, c.vhost = v, vhost
	id, lerr := c.srv.Broker.AdmitConnection(broker.ConnectionInfo{
		Stats:    broker.StatsOf(c.nc),
		Protocol: "AMQP 1-0", Remote: c.nc.RemoteAddr().String(),
		User: c.user, VHost: vhost, State: "running", Blocked: c.throttle.Blocked,
		Local: c.nc.LocalAddr().String(), Close: func(reason string) {
			c.throttle.Kill()
			c.closeWith(newError(condConnectionForced, "%s", reason))
		},
		Details: map[string]any{"container_id": container},
	})
	if lerr != nil {
		// RabbitMQ words the vhost limit slightly differently on AMQP 1.0.
		text := lerr.Error()
		if !lerr.User {
			text = fmt.Sprintf("access to vhost '%s' refused for user '%s': vhost connection limit (%d) is reached", vhost, c.user, lerr.Limit)
		}
		c.closeWith(newError("amqp:resource-limit-exceeded", "%s", text))
		return false
	}
	c.connID = id
	c.pid, c.connectedAt = c.srv.Broker.NewPid(), time.Now()
	c.emitConnectionCreated()
	if peerIdle > 0 {
		go c.heartbeat(time.Duration(peerIdle) * time.Millisecond / 2)
	}
	go c.flushLoop()
	return true
}

func (c *conn) sendOpen() {
	b := c.srv.Broker
	props := orderedMap{
		{symbol("cluster_name"), b.ClusterName()},
		{symbol("copyright"), "Copyright (c) 2026 Ricardo Robles Fernández"},
		{symbol("information"), "BunnyMQ " + c.srv.Version + ", a RabbitMQ-compatible broker. Website: https://github.com/rroblf01/bunnymq"},
		{symbol("node"), b.NodeName()},
		{symbol("platform"), "BunnyMQ/Go"},
		{symbol("product"), "RabbitMQ"},
		{symbol("version"), RabbitMQVersion},
	}
	_ = c.send(FrameAMQP, 0, perfOpen, []any{
		b.NodeName(), nil, c.maxFrame, uint16(channelMax), uint32(idleTimeout.Milliseconds()),
		nil, nil, []string{"LINK_PAIR_V1_0", "ANONYMOUS-RELAY"}, nil, props,
	}, nil)
}

// heartbeat sends empty frames so the client's idle timeout never fires.
func (c *conn) heartbeat(every time.Duration) {
	if every < time.Second {
		every = time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	empty := []byte{0, 0, 0, 8, 2, 0, 0, 0}
	for {
		select {
		case <-c.done:
			return
		case <-t.C:
			if c.writeRaw(empty) != nil {
				return
			}
		}
	}
}

// closeWith closes the connection with an error.
func (c *conn) closeWith(err *amqpError) {
	if c.closed.Load() {
		return
	}
	_ = c.send(FrameAMQP, 0, perfClose, []any{err.value()}, nil)
	c.close()
}

func (c *conn) close() {
	if c.closed.Swap(true) {
		return
	}
	close(c.done)
	_ = c.nc.Close()
	for ch, s := range c.sessions {
		s.teardown()
		delete(c.sessions, ch)
	}
	if c.v != nil {
		c.v.DeleteExclusive(c.owner())
	}
	if c.connID != 0 {
		c.emitConnectionClosed()
		c.srv.Broker.UnregisterConnection(c.connID)
	}
}

// owner identifies the connection as the owner of exclusive queues.
func (c *conn) owner() string { return fmt.Sprintf("amqp10-%d", c.connID) }

func (c *conn) handleBegin(f *frame) bool {
	if field(f.Fields, 0) != nil {
		c.closeWith(newError("amqp:illegal-state", "remote-channel set in begin"))
		return false
	}
	if f.Channel > channelMax {
		c.closeWith(newError("amqp:connection:framing-error", "channel %d exceeds channel-max %d", f.Channel, channelMax))
		return false
	}
	if _, ok := c.sessions[f.Channel]; ok {
		c.closeWith(newError("amqp:illegal-state", "channel %d already in use", f.Channel))
		return false
	}
	s := &session{
		c: c, channel: f.Channel, pid: c.srv.Broker.NewPid(),
		links:                make(map[uint32]*link),
		pairs:                make(map[string]*mgmtPair),
		closing:              make(map[uint32]bool),
		unsettled:            make(map[uint32]*outDelivery),
		nextIncomingID:       asUint(field(f.Fields, 1)),
		incomingWindow:       maxIncomingWindow,
		remoteIncomingWindow: asUint(field(f.Fields, 2)),
	}
	c.sessions[f.Channel] = s
	hm := uint32(handleMax)
	if v := field(f.Fields, 4); v != nil && asUint(v) < hm {
		hm = asUint(v)
	}
	_ = c.send(FrameAMQP, f.Channel, perfBegin, []any{
		f.Channel, uint32(0), uint32(maxIncomingWindow), uint32(0xffffffff), hm,
	}, nil)
	return true
}

// pubOutcome is the disposition of a publish: it is sent once the outcome
// is known and every persisted copy is on disk.
type pubOutcome struct {
	s     *session
	id    uint32
	state any
	n     atomic.Int32
}

// step records one of the two events the disposition waits for.
func (p *pubOutcome) step() {
	if p.n.Add(1) != 2 {
		return
	}
	c := p.s.c
	c.pendMu.Lock()
	c.pending = append(c.pending, p)
	c.pendMu.Unlock()
	select {
	case c.pendSig <- struct{}{}:
	default:
	}
}

// flushLoop sends the dispositions of publishes confirmed by the store.
func (c *conn) flushLoop() {
	for {
		select {
		case <-c.done:
			return
		case <-c.pendSig:
			c.flushPending()
		}
	}
}

// flushPending sends pending dispositions, merging consecutive delivery ids
// with the same outcome into ranges.
func (c *conn) flushPending() {
	c.pendMu.Lock()
	batch := c.pending
	c.pending = nil
	c.pendMu.Unlock()
	for i := 0; i < len(batch); {
		p := batch[i]
		j := i + 1
		last := p.id
		_, accepted := p.state.(acceptedState)
		for j < len(batch) && batch[j].s == p.s && batch[j].id == last+1 {
			if _, ok := batch[j].state.(acceptedState); !ok || !accepted {
				break
			}
			last = batch[j].id
			j++
		}
		p.s.sendDisposition(p.id, last, p.state)
		i = j
	}
}

// Delivery states.
type acceptedState struct{}

func stateValue(state any) any {
	switch x := state.(type) {
	case acceptedState:
		return described{Desc: uint64(descAccepted), Value: []any{}}
	case *amqpError:
		return described{Desc: uint64(descRejected), Value: []any{x.value()}}
	}
	return described{Desc: uint64(descReleased), Value: []any{}}
}
