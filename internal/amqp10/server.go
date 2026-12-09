// Package amqp10 implements an AMQP 1.0 server backed by the BunnyMQ core.
package amqp10

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Server serves AMQP 1.0 connections.
type Server struct {
	Broker   *broker.Broker
	VHost    string
	Version  string
	Log      *slog.Logger
	MaxFrame uint32
}

func (s *Server) maxFrame() uint32 {
	if s.MaxFrame == 0 {
		return 1 << 20
	}
	return s.MaxFrame
}

// Serve handles one AMQP 1.0 connection. The protocol header is read from br.
func (s *Server) Serve(nc net.Conn, br *bufio.Reader) {
	c := &conn{
		srv: s, nc: nc, br: br,
		bw:       bufio.NewWriterSize(nc, 32<<10),
		sessions: make(map[uint16]*session),
		maxFrame: s.maxFrame(),
		throttle: broker.NewConnThrottle(),
	}
	_ = nc.SetDeadline(time.Now().Add(15 * time.Second))
	header := make([]byte, 8)
	if _, err := io.ReadFull(br, header); err != nil {
		nc.Close()
		return
	}
	switch string(header) {
	case ProtocolHeader:
		c.user = "guest"
		if err := c.writeRaw([]byte(ProtocolHeader)); err != nil {
			nc.Close()
			return
		}
	case SASLHeader:
		if !c.sasl() {
			nc.Close()
			return
		}
		if _, err := io.ReadFull(br, header); err != nil || string(header) != ProtocolHeader {
			nc.Close()
			return
		}
	default:
		nc.Close()
		return
	}
	vhost := s.VHost
	if vhost == "" {
		vhost = "/"
	}
	v, ok := s.Broker.VHost(vhost)
	if !ok || !s.Broker.Auth().HasVHost(c.user, vhost) {
		nc.Close()
		return
	}
	c.v = v
	c.vhost = vhost
	_ = nc.SetDeadline(time.Time{})
	c.connID = s.Broker.RegisterConnection(broker.ConnectionInfo{
		Protocol: "AMQP 1.0", Remote: nc.RemoteAddr().String(),
		User: c.user, VHost: vhost, State: "running", Blocked: c.throttle.Blocked,
		Local: nc.LocalAddr().String(), Close: func(string) { c.throttle.Kill(); _ = nc.Close() },
	})
	c.readLoop()
}

type conn struct {
	srv *Server
	nc  net.Conn
	br  *bufio.Reader
	bw  *bufio.Writer

	writeMu sync.Mutex
	closed  atomic.Bool

	connID    uint64
	container string
	user      string
	vhost     string
	v         *broker.VHost
	maxFrame  uint32

	sessions map[uint16]*session
	throttle *broker.ConnThrottle
}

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
	frame := encodeFrame(typ, channel, desc, fields, payload)
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return errors.New("amqp10: closed")
	}
	if _, err := c.bw.Write(frame); err != nil {
		return err
	}
	return c.bw.Flush()
}

func (c *conn) sasl() bool {
	if err := c.writeRaw([]byte(SASLHeader)); err != nil {
		return false
	}
	mechanisms := []string{"PLAIN"}
	_ = c.send(FrameSASL, 0, perfSASLMechanisms, []any{mechanisms}, nil)
	f, err := readFrame(c.br, c.maxFrame)
	if err != nil || f.Desc != perfSASLInit {
		return false
	}
	mech := asString(field(f.Fields, 0))
	resp, _ := field(f.Fields, 1).([]byte)
	var user, pass string
	switch mech {
	case "PLAIN":
		parts := bytes.Split(resp, []byte{0})
		if len(parts) < 3 {
			_ = c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(1), []byte("invalid response")}, nil)
			return false
		}
		user, pass = string(parts[1]), string(parts[2])
	default:
		_ = c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(1), []byte("unsupported mechanism")}, nil)
		return false
	}
	if !c.srv.Broker.Auth().Authenticate(user, pass, c.nc.RemoteAddr()) {
		_ = c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(1), []byte("authentication failed")}, nil)
		return false
	}
	c.user = user
	if err := c.send(FrameSASL, 0, perfSASLOutcome, []any{uint8(0), nil}, nil); err != nil {
		return false
	}
	return c.writeRaw([]byte(ProtocolHeader)) == nil
}

func (c *conn) readLoop() {
	defer c.close()
	for {
		f, err := readFrame(c.br, c.maxFrame)
		if err != nil {
			return
		}
		if f.Type != FrameAMQP {
			continue
		}
		switch f.Desc {
		case perfOpen:
			c.handleOpen(f)
		case perfClose:
			c.send(FrameAMQP, 0, perfClose, []any{nil}, nil)
			return
		case perfBegin:
			c.handleBegin(f)
		case perfAttach:
			c.handleAttach(f)
		case perfFlow:
			c.handleFlow(f)
		case perfTransfer:
			c.handleTransfer(f)
			if !c.throttle.Wait(c.srv.Broker.Alarms()) {
				return
			}
		case perfDisposition:
			c.handleDisposition(f)
		case perfDetach:
			c.handleDetach(f)
		case perfEnd:
			s := c.sessions[f.Channel]
			if s != nil {
				_ = c.send(FrameAMQP, f.Channel, perfEnd, []any{nil}, nil)
				delete(c.sessions, f.Channel)
			}
		}
	}
}

func (c *conn) handleOpen(f *frame) {
	container := asString(field(f.Fields, 0))
	if container == "" {
		container = "bunnymq"
	}
	c.container = container
	c.srv.Broker.UpdateConnection(c.connID, func(ci *broker.ConnectionInfo) {
		ci.Details = map[string]any{"container_id": container}
	})
	props := map[string]any{
		"product": "BunnyMQ", "version": c.srv.Version,
		"platform":  "Go",
		"copyright": "Copyright (c) 2026 Ricardo Robles Fernández",
	}
	_ = c.send(FrameAMQP, 0, perfOpen, []any{
		"BunnyMQ-" + c.srv.Version, "", uint32(c.maxFrame), uint16(2047), uint32(0),
		nil, nil, nil, nil, props,
	}, nil)
}

func (c *conn) handleBegin(f *frame) {
	s := &session{channel: f.Channel, conn: c, links: make(map[uint32]*link), nextOutgoing: 0}
	c.sessions[f.Channel] = s
	_ = c.send(FrameAMQP, f.Channel, perfBegin, []any{
		f.Channel, uint32(0), uint32(2048), uint32(2048), uint32(0xffffffff),
		nil, nil, nil,
	}, nil)
}

func (c *conn) handleAttach(f *frame) {
	s := c.sessions[f.Channel]
	if s == nil {
		return
	}
	name := asString(field(f.Fields, 0))
	handle := asUint(field(f.Fields, 1))
	role := asBool(field(f.Fields, 2))
	source := field(f.Fields, 5)
	target := field(f.Fields, 6)
	l := &link{
		conn: c, session: s, handle: handle, name: name, role: role,
		unsettled: make(map[uint32]*outDelivery),
	}
	if role {
		// Client is a receiver: it wants messages from a queue.
		addr := asString(describedField(source, 0))
		queueName := addressQueue(addr)
		if queueName == "" {
			_ = c.send(FrameAMQP, f.Channel, perfDetach, []any{handle, true, nil}, nil)
			return
		}
		if !c.srv.Broker.Auth().Can(c.user, c.vhost, queueName, "read") {
			_ = c.send(FrameAMQP, f.Channel, perfDetach, []any{handle, true, nil}, nil)
			return
		}
		q, ok := c.v.Queue(queueName)
		if !ok {
			q, _ = c.v.DeclareQueue(queueName, false, false, false, false, nil, "")
		}
		if q == nil {
			_ = c.send(FrameAMQP, f.Channel, perfDetach, []any{handle, true, nil}, nil)
			return
		}
		l.queue = q
		l.consumer = &broker.Consumer{Tag: "amqp10-" + name, Queue: q, Sink: l}
		if err := q.AddConsumer(l.consumer); err != nil {
			_ = c.send(FrameAMQP, f.Channel, perfDetach, []any{handle, true, nil}, nil)
			return
		}
		l.consumer.Ready.Store(true)
	} else {
		// Client is a sender: it publishes to a queue or exchange.
		addr := asString(describedField(target, 0))
		l.exchange, l.routingKey, l.queueName = addressPublish(addr)
		if l.queueName != "" {
			if !c.srv.Broker.Auth().Can(c.user, c.vhost, l.queueName, "write") {
				_ = c.send(FrameAMQP, f.Channel, perfDetach, []any{handle, true, nil}, nil)
				return
			}
			if _, ok := c.v.Queue(l.queueName); !ok {
				_, _ = c.v.DeclareQueue(l.queueName, false, false, false, false, nil, "")
			}
		} else if !c.srv.Broker.Auth().Can(c.user, c.vhost, l.exchange, "write") {
			_ = c.send(FrameAMQP, f.Channel, perfDetach, []any{handle, true, nil}, nil)
			return
		}
		l.incomingCredit = 1000
	}
	s.links[handle] = l
	l.registryID = c.srv.Broker.RegisterSubscription(broker.SubscriptionInfo{
		Protocol: "AMQP 1.0", ConnectionID: c.connID, User: c.user, VHost: c.vhost,
		Queue:       firstNonEmpty(l.queueName, l.routingKey),
		Destination: asString(describedField(source, 0)),
		ConsumerTag: name,
	})
	sourceDesc := source
	targetDesc := target
	_ = c.send(FrameAMQP, f.Channel, perfAttach, []any{
		name, handle, role, uint8(0), uint8(0), sourceDesc, targetDesc,
		nil, false, uint32(0),
	}, nil)
	if !role {
		l.sendFlow(1000)
	}
}

func (c *conn) handleFlow(f *frame) {
	s := c.sessions[f.Channel]
	if s == nil {
		return
	}
	handle := asUint(field(f.Fields, 4))
	l := s.links[handle]
	if l == nil {
		return
	}
	credit := asUint(field(f.Fields, 6))
	l.mu.Lock()
	l.credit += credit
	l.mu.Unlock()
	if l.queue != nil {
		l.queue.Notify()
	}
}

func (c *conn) handleTransfer(f *frame) {
	s := c.sessions[f.Channel]
	if s == nil {
		return
	}
	handle := asUint(field(f.Fields, 0))
	l := s.links[handle]
	if l == nil || l.role {
		return
	}
	deliveryID := asUint(field(f.Fields, 1))
	settled := asBool(field(f.Fields, 4))
	more := asBool(field(f.Fields, 5))
	aborted := asBool(field(f.Fields, 9))
	l.mu.Lock()
	if aborted {
		l.assembly = nil
		l.mu.Unlock()
		return
	}
	l.assembly = append(l.assembly, f.Payload...)
	if more {
		l.mu.Unlock()
		return
	}
	payload := l.assembly
	l.assembly = nil
	l.incomingCredit--
	l.mu.Unlock()

	msg := parseMessage(payload)
	msg.Exchange = linkExchange(l)
	msg.RoutingKey = linkRoutingKey(l)
	res, err := c.v.PublishMessage(msg.Exchange, msg.RoutingKey, msg)
	if err != nil || res.Rejected > 0 {
		c.sendDisposition(f.Channel, deliveryID, false)
		return
	}
	if !settled {
		c.sendDisposition(f.Channel, deliveryID, true)
	}
	l.mu.Lock()
	credit := l.incomingCredit
	l.mu.Unlock()
	if credit < 500 {
		l.mu.Lock()
		l.incomingCredit += 1000
		credit = l.incomingCredit
		l.mu.Unlock()
		l.sendFlow(1000)
	}
}

func linkExchange(l *link) string { return l.exchange }
func linkRoutingKey(l *link) string {
	if l.queueName != "" {
		return l.queueName
	}
	return l.routingKey
}

func (c *conn) sendDisposition(channel uint16, deliveryID uint32, accepted bool) {
	state := any(described{Desc: uint64(descAccepted), Value: nil})
	if !accepted {
		state = described{Desc: uint64(descRejected), Value: nil}
	}
	_ = c.send(FrameAMQP, channel, perfDisposition, []any{
		true, deliveryID, deliveryID, true, state, false,
	}, nil)
}

func (c *conn) handleDisposition(f *frame) {
	s := c.sessions[f.Channel]
	if s == nil {
		return
	}
	first := asUint(field(f.Fields, 1))
	last := asUint(field(f.Fields, 2))
	state := field(f.Fields, 4)
	accepted := describedCode(state) == descAccepted
	for handle, l := range s.links {
		_ = handle
		l.mu.Lock()
		var ids []uint32
		for id := range l.unsettled {
			if id >= first && id <= last {
				ids = append(ids, id)
			}
		}
		for _, id := range ids {
			d := l.unsettled[id]
			delete(l.unsettled, id)
			if accepted {
				d.consumer.Queue.Ack(d.consumer, d.entry.ID)
			} else {
				d.consumer.Queue.Requeue(d.consumer, d.entry.ID)
			}
		}
		l.mu.Unlock()
	}
}

func describedCode(v any) uint64 {
	if d, ok := v.(described); ok {
		return asUlong(d.Desc)
	}
	return 0
}

func (c *conn) handleDetach(f *frame) {
	s := c.sessions[f.Channel]
	if s == nil {
		return
	}
	handle := asUint(field(f.Fields, 0))
	if l := s.links[handle]; l != nil {
		c.srv.Broker.UnregisterSubscription(l.registryID)
		if l.consumer != nil && l.queue != nil {
			l.queue.RemoveConsumer(l.consumer)
		}
		delete(s.links, handle)
	}
	_ = c.send(FrameAMQP, f.Channel, perfDetach, []any{handle, true, nil}, nil)
}

func (c *conn) close() {
	if c.closed.Swap(true) {
		return
	}
	for _, s := range c.sessions {
		for _, l := range s.links {
			c.srv.Broker.UnregisterSubscription(l.registryID)
			if l.consumer != nil && l.queue != nil {
				l.queue.RemoveConsumer(l.consumer)
			}
		}
	}
	c.srv.Broker.UnregisterConnection(c.connID)
	_ = c.nc.Close()
}

type session struct {
	channel      uint16
	conn         *conn
	links        map[uint32]*link
	nextOutgoing uint32
}

type outDelivery struct {
	consumer *broker.Consumer
	entry    model.Entry
}

type link struct {
	conn    *conn
	session *session
	handle  uint32
	name    string
	role    bool // true = receiver (client receives)

	mu             sync.Mutex
	credit         uint32
	incomingCredit uint32
	nextDelivery   uint32
	unsettled      map[uint32]*outDelivery
	assembly       []byte

	queue      *broker.Queue
	consumer   *broker.Consumer
	exchange   string
	routingKey string
	queueName  string
	registryID string
}

func (l *link) sendFlow(credit uint32) {
	_ = l.conn.send(FrameAMQP, l.session.channel, perfFlow, []any{
		uint32(0), uint32(2048), l.session.nextOutgoing, uint32(2048),
		l.handle, uint32(0), credit, uint32(0), false, false,
	}, nil)
}

// CanDeliver implements broker.DeliverySink.
func (l *link) CanDeliver(*broker.Consumer) bool {
	if l.conn.closed.Load() {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.credit > 0
}

// Deliver implements broker.DeliverySink.
func (l *link) Deliver(consumer *broker.Consumer, e model.Entry) error {
	l.mu.Lock()
	if l.credit == 0 {
		l.mu.Unlock()
		return errors.New("amqp10: no link credit")
	}
	l.credit--
	id := l.nextDelivery
	l.nextDelivery++
	l.unsettled[id] = &outDelivery{consumer: consumer, entry: e}
	l.mu.Unlock()

	payload := encodeMessage(e.Message)
	tag := []byte(fmt.Sprintf("%d", id))
	fields := []any{
		l.handle, id, tag, uint32(0), false, false, uint8(0), nil, false, false, false,
	}
	if err := l.conn.send(FrameAMQP, l.session.channel, perfTransfer, fields, payload); err != nil {
		l.mu.Lock()
		delete(l.unsettled, id)
		l.mu.Unlock()
		return err
	}
	l.conn.srv.Broker.Stats().Delivered.Add(1)
	return nil
}

// ConsumerCancelled implements the optional queue callback.
func (l *link) ConsumerCancelled(consumer *broker.Consumer, tag string) {
	// The queue is going away. The link is removed by detach or connection
	// close; mutating the session map from the queue goroutine would race with
	// the connection reader.
	l.conn.srv.Broker.UnregisterSubscription(l.registryID)
	l.mu.Lock()
	l.consumer = nil
	l.mu.Unlock()
}

func addressQueue(addr string) string {
	addr = strings.TrimSpace(addr)
	switch {
	case strings.HasPrefix(addr, "queue://"):
		return strings.TrimPrefix(addr, "queue://")
	case strings.HasPrefix(addr, "/queues/"):
		return strings.TrimPrefix(addr, "/queues/")
	case strings.HasPrefix(addr, "/queue/"):
		return strings.TrimPrefix(addr, "/queue/")
	case strings.HasPrefix(addr, "topic://"):
		return "" // topics are for senders
	}
	return addr
}

func addressPublish(addr string) (exchange, key, queue string) {
	addr = strings.TrimSpace(addr)
	switch {
	case strings.HasPrefix(addr, "queue://"):
		return "", "", strings.TrimPrefix(addr, "queue://")
	case strings.HasPrefix(addr, "/queues/"):
		return "", "", strings.TrimPrefix(addr, "/queues/")
	case strings.HasPrefix(addr, "/queue/"):
		return "", "", strings.TrimPrefix(addr, "/queue/")
	case strings.HasPrefix(addr, "/exchanges/"):
		rest := strings.TrimPrefix(addr, "/exchanges/")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) == 2 {
			return parts[0], parts[1], ""
		}
		return parts[0], "", ""
	case strings.HasPrefix(addr, "exchange://"):
		rest := strings.TrimPrefix(addr, "exchange://")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) == 2 {
			return parts[0], parts[1], ""
		}
		return parts[0], "", ""
	case strings.HasPrefix(addr, "topic://"):
		return "amq.topic", strings.TrimPrefix(addr, "topic://"), ""
	}
	return "", "", addr
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func randomTag() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func parseMessage(payload []byte) *model.Message {
	msg := &model.Message{Properties: model.Properties{DeliveryMode: 1}}
	d := newDecoder(payload)
	for d.pos < len(payload) && d.err == nil {
		v := d.value()
		if d.err != nil {
			break
		}
		desc, ok := v.(described)
		if !ok {
			continue
		}
		switch asUlong(desc.Desc) {
		case 0x70: // header
			fields := asList(desc.Value)
			if asBool(field(fields, 0)) {
				msg.Properties.DeliveryMode = 2
			}
		case 0x73: // properties
			fields := asList(desc.Value)
			if s := asString(field(fields, 0)); s != "" {
				msg.Properties.MessageID = s
			}
			if b, ok := field(fields, 1).([]byte); ok {
				msg.Properties.UserID = string(b)
			}
			msg.Properties.ReplyTo = asString(field(fields, 4))
			msg.Properties.CorrelationID = asString(field(fields, 5))
			msg.Properties.ContentType = asString(field(fields, 6))
			msg.Properties.ContentEncoding = asString(field(fields, 7))
			if t, ok := field(fields, 9).(time.Time); ok {
				msg.Properties.Timestamp = t.UnixMilli()
			}
			msg.Properties.Type = asString(field(fields, 3))
		case 0x74: // application-properties
			m := asMap(desc.Value)
			if len(m) > 0 {
				msg.Properties.Headers = model.Table(m)
			}
		case 0x75: // data
			if b, ok := desc.Value.([]byte); ok {
				msg.Body = append(msg.Body, b...)
			}
		case 0x77: // amqp-value
			switch x := desc.Value.(type) {
			case string:
				msg.Body = append(msg.Body, x...)
			case []byte:
				msg.Body = append(msg.Body, x...)
			default:
				msg.Body = append(msg.Body, fmt.Sprint(x)...)
			}
		}
	}
	return msg
}

func encodeMessage(msg *model.Message) []byte {
	var out []byte
	enc := func(v any) {
		e := &encoder{}
		e.value(v)
		out = append(out, e.b...)
	}
	if msg.Persistent() {
		enc(described{Desc: uint64(0x70), Value: []any{true, uint8(0), nil, false, nil}})
	}
	fields := make([]any, 13)
	if msg.Properties.MessageID != "" {
		fields[0] = msg.Properties.MessageID
	}
	if msg.Properties.UserID != "" {
		fields[1] = []byte(msg.Properties.UserID)
	}
	if msg.Properties.Type != "" {
		fields[3] = msg.Properties.Type
	}
	if msg.Properties.ReplyTo != "" {
		fields[4] = msg.Properties.ReplyTo
	}
	if msg.Properties.CorrelationID != "" {
		fields[5] = msg.Properties.CorrelationID
	}
	if msg.Properties.ContentType != "" {
		fields[6] = symbol(msg.Properties.ContentType)
	}
	if msg.Properties.ContentEncoding != "" {
		fields[7] = symbol(msg.Properties.ContentEncoding)
	}
	if msg.Properties.Timestamp != 0 {
		fields[9] = time.UnixMilli(msg.Properties.Timestamp).UTC()
	}
	enc(described{Desc: uint64(0x73), Value: fields})
	if len(msg.Properties.Headers) > 0 {
		enc(described{Desc: uint64(0x74), Value: map[string]any(msg.Properties.Headers)})
	}
	enc(described{Desc: uint64(0x75), Value: msg.Body})
	return out
}
