// Package stomp implements a STOMP 1.0/1.1/1.2 server backed by BunnyMQ.
package stomp

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Server serves STOMP connections.
type Server struct {
	Broker  *broker.Broker
	VHost   string
	Version string
	Log     *slog.Logger
}

type frame struct {
	command string
	headers map[string]string
	body    []byte
}

type subscription struct {
	id         string
	dest       string
	ackMode    string
	queue      *broker.Queue
	cons       *broker.Consumer
	registryID string
}

type delivery struct {
	sub   *subscription
	entry model.Entry
}

type txOp struct {
	kind  string // send, ack or nack
	frame frame
}

type conn struct {
	srv *Server
	nc  net.Conn
	br  *bufio.Reader
	// closing makes the read loop close the connection after the frame.
	closing bool

	// Outgoing frames are appended to pending and written by writer, so a
	// client that reads slowly never blocks the queue dispatcher. queued
	// counts the bytes not yet written; above writeHighWater the
	// connection's subscriptions stop receiving deliveries until the writer
	// drains below writeLowWater.
	writeMu    sync.Mutex
	pendMu     sync.Mutex
	pending    []byte
	queued     atomic.Int64
	congested  atomic.Bool
	wake       chan struct{}
	writerDone chan struct{}

	stateMu sync.Mutex
	closed  atomic.Bool
	connID  uint64

	id   string
	user string
	v    *broker.VHost

	subs    map[string]*subscription
	unacked map[string]*delivery
	tx      map[string][]txOp

	heartbeatIn  time.Duration
	heartbeatOut time.Duration
	done         chan struct{}
	// pid and chPid name the connection and its channel in events;
	// version is the negotiated STOMP version.
	pid, chPid  string
	version     string
	connectedAt time.Time
	throttle    *broker.ConnThrottle
}

// Serve handles one STOMP connection.
func (s *Server) Serve(nc net.Conn, br *bufio.Reader) {
	c := &conn{
		srv: s, nc: nc, br: br,
		id: randomSession(), subs: make(map[string]*subscription),
		unacked: make(map[string]*delivery), tx: make(map[string][]txOp),
		done: make(chan struct{}), wake: make(chan struct{}, 1), throttle: broker.NewConnThrottle(),
		writerDone: make(chan struct{}),
	}
	_ = nc.SetDeadline(time.Now().Add(15 * time.Second))
	f, err := readFrame(br)
	if err != nil || (f.command != "CONNECT" && f.command != "STOMP") {
		nc.Close()
		return
	}
	if !c.connect(f) {
		_ = c.flushPending()
		nc.Close()
		return
	}
	_ = nc.SetDeadline(time.Time{})
	go c.writer()
	c.readLoop()
}

// forceClose closes the connection from the management API.
func (c *conn) forceClose(string) {
	c.throttle.Kill()
	_ = c.nc.Close()
}

func randomSession() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "session-" + hex.EncodeToString(b[:])
}

func (c *conn) connect(f *frame) bool {
	login := f.headers["login"]
	passcode := f.headers["passcode"]
	if login == "" {
		login = "guest"
	}
	if passcode == "" {
		passcode = "guest"
	}
	// As RabbitMQ, the host header names the vhost (even when empty).
	vhost, ok := f.headers["host"]
	if !ok {
		vhost = c.srv.VHost
		if vhost == "" {
			vhost = "/"
		}
	}
	name, authOK := c.srv.Broker.Auth().Login(auth.LoginRequest{Username: login, Password: passcode, Remote: c.nc.RemoteAddr(),
		Extra: [][2]string{{"vhost", vhost}}})
	if _, exists := c.srv.Broker.VHost(vhost); exists {
		// RabbitMQ checks the vhost before the credentials.
		c.emitAuthentication(authOK, login)
	}
	if !authOK {
		// As RabbitMQ's STOMP plugin.
		c.writeFrame("ERROR", map[string]string{"message": "Bad CONNECT", "content-type": "text/plain", "version": "1.0,1.1,1.2"},
			[]byte("Access refused for user '"+login+"'"))
		return false
	}
	login = name
	v, ok := c.srv.Broker.VHost(vhost)
	if !ok || !c.srv.Broker.Auth().HasVHostFrom(login, vhost, c.nc.RemoteAddr(), nil) {
		c.writeFrame("ERROR", map[string]string{"message": "Bad CONNECT", "content-type": "text/plain", "version": "1.0,1.1,1.2"},
			[]byte("Virtual host '"+vhost+"' access denied"))
		return false
	}
	c.v = v
	c.user = login
	if hb, ok := f.headers["heart-beat"]; ok {
		parts := strings.Split(hb, ",")
		if len(parts) == 2 {
			cx, _ := strconv.Atoi(strings.TrimSpace(parts[0]))
			cy, _ := strconv.Atoi(strings.TrimSpace(parts[1]))
			if cx > 0 {
				c.heartbeatIn = time.Duration(cx) * time.Millisecond
			}
			if cy > 0 {
				c.heartbeatOut = time.Duration(cy) * time.Millisecond
			}
		}
	}
	id, lerr := c.srv.Broker.AdmitConnection(broker.ConnectionInfo{
		Stats:    broker.StatsOf(c.nc),
		Protocol: "STOMP " + negotiateVersion(f.headers["accept-version"]), Remote: c.nc.RemoteAddr().String(),
		User: login, VHost: vhost, State: "running",
		Local: c.nc.LocalAddr().String(), Close: c.forceClose, Blocked: c.throttle.Blocked,
		Details: map[string]any{"session_id": c.id, "accept_version": f.headers["accept-version"]},
	})
	if lerr != nil {
		c.sendError(lerr.Error())
		return false
	}
	c.connID = id
	c.version = negotiateVersion(f.headers["accept-version"])
	c.pid, c.chPid, c.connectedAt = c.srv.Broker.NewPid(), c.srv.Broker.NewPid(), time.Now()
	c.emitConnectionCreated()
	headers := map[string]string{
		"version": "1.2", "session": c.id, "server": "BunnyMQ/" + c.srv.Version,
		"heart-beat": "0,0",
	}
	c.writeFrame("CONNECTED", headers, nil)
	if c.heartbeatOut > 0 {
		go c.heartbeatLoop()
	}
	return true
}

func (c *conn) heartbeatLoop() {
	period := c.heartbeatOut / 2
	if period < 100*time.Millisecond {
		period = 100 * time.Millisecond
	}
	t := time.NewTicker(period)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			if c.enqueue([]byte("\n")) != nil {
				return
			}
		case <-c.done:
			return
		}
	}
}

func (c *conn) readLoop() {
	for {
		if c.heartbeatIn > 0 {
			_ = c.nc.SetReadDeadline(time.Now().Add(c.heartbeatIn * 2))
		}
		f, err := readFrame(c.br)
		if err != nil {
			c.cleanup()
			return
		}
		switch f.command {
		case "SEND":
			c.handleSend(f)
			if !c.throttle.Wait(c.srv.Broker.Alarms()) {
				c.cleanup()
				return
			}
		case "SUBSCRIBE":
			c.handleSubscribe(f)
			if c.closing {
				c.cleanup()
				return
			}
		case "UNSUBSCRIBE":
			c.handleUnsubscribe(f)
		case "ACK":
			c.handleAck(f, true)
		case "NACK":
			c.handleAck(f, false)
		case "BEGIN":
			c.tx[f.headers["transaction"]] = nil
		case "COMMIT":
			c.handleCommit(f)
		case "ABORT":
			delete(c.tx, f.headers["transaction"])
			c.receipt(f)
		case "DISCONNECT":
			c.receipt(f)
			c.cleanup()
			return
		default:
			c.sendError("unknown command " + f.command)
			c.cleanup()
			return
		}
	}
}

func (c *conn) handleSend(f *frame) {
	exchange, key := mapDestination(f.headers["destination"])
	// Publishing needs write on the exchange; the default exchange is
	// checked as "amq.default", as in RabbitMQ.
	target := exchange
	if target == "" {
		target = "amq.default"
	}
	if !c.allowed("exchange", target, "write") {
		c.sendError("access refused")
		return
	}
	if err := c.topicCheck(exchange, key, "write"); err != nil {
		c.sendError(err.Text)
		return
	}
	if dest := f.headers["destination"]; strings.HasPrefix(dest, "/queue/") {
		if _, err := c.declareQueueEndpoint(f, key); err != nil {
			c.sendError(err.Text)
			return
		}
	}
	msg, ferr := c.sendMessage(f, exchange, key)
	if ferr != nil {
		c.sendNamedError(ferr.message, ferr.body)
		return
	}
	if tx := f.headers["transaction"]; tx != "" {
		c.tx[tx] = append(c.tx[tx], txOp{kind: "send", frame: *f})
		return
	}
	if err := c.publish(exchange, key, msg); err != nil {
		c.sendError(err.Text)
		return
	}
	c.receipt(f)
}

// publish routes a message, traced by the firehose tracer.
func (c *conn) publish(exchange, key string, msg *model.Message) *broker.Error {
	res, err := c.v.PublishMessage(exchange, key, msg)
	if err == nil && c.v.Tracing() {
		c.v.TracePublish(c.traceSource(), exchange, key, msg, res.Queues)
	}
	return err
}

// traceSource identifies the connection in trace messages. RabbitMQ's
// STOMP adapter publishes on channel 1 of an internal AMQP connection.
func (c *conn) traceSource() broker.TraceSource {
	return broker.TraceSource{Connection: c.nc.RemoteAddr().String() + " -> " + c.nc.LocalAddr().String(),
		User: c.user, Channel: 1}
}

func (c *conn) handleSubscribe(f *frame) {
	id := f.headers["id"]
	dest := f.headers["destination"]
	if id == "" || dest == "" {
		c.sendError("missing id or destination")
		return
	}
	kind, name := "queue", dest
	if ex, key := mapDestination(dest); ex != "" {
		kind, name = "exchange", ex
	} else if key != "" {
		name = key
	}
	if !c.allowed(kind, name, "read") {
		c.sendError("access refused")
		return
	}
	q, err := c.ensureQueue(f, dest)
	if err != nil {
		c.sendError(err.Text)
		return
	}
	ackMode := strings.ToLower(f.headers["ack"])
	if ackMode == "" {
		ackMode = "auto"
	}
	consumer := &broker.Consumer{
		Tag: id, Queue: q, NoAck: ackMode == "auto", Sink: c,
	}
	if p, err := strconv.Atoi(f.headers["prefetch-count"]); err == nil && p > 0 {
		consumer.Prefetch = p
	}
	if q.IsStream() && !c.streamConsumer(f, q, consumer) {
		return
	}
	if err := q.AddConsumer(consumer); err != nil {
		c.sendError(err.Text)
		return
	}
	c.emitConsumer(true, consumer)
	sub := &subscription{id: id, dest: dest, ackMode: ackMode, queue: q, cons: consumer}
	sub.registryID = c.srv.Broker.RegisterSubscription(broker.SubscriptionInfo{
		Protocol: "STOMP", ConnectionID: c.connID, User: c.user, VHost: c.v.Name,
		Queue: q.Name, Destination: dest, ConsumerTag: id,
	})
	c.stateMu.Lock()
	c.subs[id] = sub
	c.stateMu.Unlock()
	consumer.Ready.Store(true)
	q.Notify()
	c.receipt(f)
}

func (c *conn) ensureQueue(f *frame, dest string) (*broker.Queue, *broker.Error) {
	name := ""
	exchange := ""
	key := ""
	switch {
	case strings.HasPrefix(dest, "/queue/"):
		name = strings.TrimPrefix(dest, "/queue/")
		exchange = ""
		key = name
	case strings.HasPrefix(dest, "/topic/"):
		name = "stomp-" + c.id + "-" + sanitize(f.headers["id"])
		exchange = "amq.topic"
		key = stompTopicKey(strings.TrimPrefix(dest, "/topic/"))
	case strings.HasPrefix(dest, "/exchange/"):
		rest := strings.TrimPrefix(dest, "/exchange/")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) != 2 {
			return nil, &broker.Error{Code: 404, Text: "invalid destination"}
		}
		exchange = parts[0]
		key = parts[1]
		name = "stomp-" + c.id + "-" + sanitize(f.headers["id"])
	case strings.HasPrefix(dest, "/amq/queue/"):
		name = strings.TrimPrefix(dest, "/amq/queue/")
	default:
		return nil, &broker.Error{Code: 404, Text: "unknown destination"}
	}
	if n := f.headers["x-queue-name"]; n != "" {
		name = n
	}
	if exchange != "" {
		if err := c.topicCheck(exchange, key, "read"); err != nil {
			return nil, err
		}
	}
	if q, ok := c.v.Queue(name); ok {
		if exchange != "" {
			_ = c.v.BindQueue(name, exchange, key, nil)
		}
		return q, nil
	}
	if strings.HasPrefix(dest, "/queue/") {
		return c.declareQueueEndpoint(f, name)
	}
	durable := f.headers["durable"] == "true"
	autoDelete := true
	exclusive := f.headers["exclusive"] == "true"
	q, err := c.v.As(c.user).DeclareQueue(name, false, durable, exclusive, autoDelete, nil, fmt.Sprintf("stomp-%d", c.connID))
	if err != nil {
		return nil, err
	}
	if exchange != "" {
		if err := c.v.As(c.user).BindQueue(name, exchange, key, nil); err != nil {
			return nil, err
		}
	}
	return q, nil
}

// declareQueueEndpoint declares the queue of a /queue/ destination, on SEND
// as on SUBSCRIBE, as RabbitMQ's STOMP plugin does: durable unless the
// durable or persistent header says otherwise, with the auto-delete and
// exclusive headers and the x- argument headers. An existing queue is used
// as it is.
func (c *conn) declareQueueEndpoint(f *frame, name string) (*broker.Queue, *broker.Error) {
	if q, ok := c.v.Queue(name); ok {
		return q, nil
	}
	durable := true
	for _, h := range []string{"persistent", "durable"} {
		if v, ok := f.headers[h]; ok {
			durable = v == "true"
		}
	}
	args, err := queueArguments(f.headers)
	if err != nil {
		return nil, err
	}
	return c.v.As(c.user).DeclareQueue(name, false, durable, f.headers["exclusive"] == "true", f.headers["auto-delete"] == "true",
		args, fmt.Sprintf("stomp-%d", c.connID))
}

// queueArguments are the queue arguments given as STOMP headers.
func queueArguments(h map[string]string) (model.Table, *broker.Error) {
	var args model.Table
	for _, k := range []string{"x-dead-letter-exchange", "x-dead-letter-routing-key", "x-max-age", "x-queue-type"} {
		if v, ok := h[k]; ok {
			if args == nil {
				args = model.Table{}
			}
			args[k] = strings.TrimSpace(v)
		}
	}
	for _, k := range []string{"x-expires", "x-max-length", "x-max-length-bytes", "x-max-priority", "x-message-ttl",
		"x-stream-max-segment-size-bytes", "x-stream-filter-size-bytes"} {
		if v, ok := h[k]; ok {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return nil, &broker.Error{Code: 406, Text: "invalid " + k + " header"}
			}
			if args == nil {
				args = model.Table{}
			}
			args[k] = n
		}
	}
	return args, nil
}

func stompTopicKey(s string) string {
	return strings.ReplaceAll(s, "/", ".")
}

func sanitize(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" {
		return "sub"
	}
	if len(out) > 48 {
		out = out[:48]
	}
	return out
}

func mapDestination(dest string) (string, string) {
	switch {
	case strings.HasPrefix(dest, "/queue/"):
		return "", strings.TrimPrefix(dest, "/queue/")
	case strings.HasPrefix(dest, "/topic/"):
		return "amq.topic", stompTopicKey(strings.TrimPrefix(dest, "/topic/"))
	case strings.HasPrefix(dest, "/exchange/"):
		rest := strings.TrimPrefix(dest, "/exchange/")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) == 2 {
			return parts[0], parts[1]
		}
	case strings.HasPrefix(dest, "/amq/queue/"):
		return "", strings.TrimPrefix(dest, "/amq/queue/")
	}
	return "", dest
}

func (c *conn) handleUnsubscribe(f *frame) {
	id := f.headers["id"]
	c.stateMu.Lock()
	sub, ok := c.subs[id]
	if ok {
		delete(c.subs, id)
	}
	c.stateMu.Unlock()
	if ok {
		c.srv.Broker.UnregisterSubscription(sub.registryID)
		sub.queue.RemoveConsumer(sub.cons)
		c.emitConsumer(false, sub.cons)
		c.removeUnacked(id)
	}
	c.receipt(f)
}

func (c *conn) removeUnacked(subID string) {
	c.stateMu.Lock()
	var pending []*delivery
	for id, d := range c.unacked {
		if d.sub.id == subID {
			pending = append(pending, d)
			delete(c.unacked, id)
		}
	}
	c.stateMu.Unlock()
	for _, d := range pending {
		d.sub.queue.Requeue(d.sub.cons, d.entry.ID)
	}
}

func (c *conn) handleAck(f *frame, ack bool) {
	if tx := f.headers["transaction"]; tx != "" {
		kind := "nack"
		if ack {
			kind = "ack"
		}
		c.tx[tx] = append(c.tx[tx], txOp{kind: kind, frame: *f})
		return
	}
	c.applyAck(f, ack)
}

func (c *conn) applyAck(f *frame, ack bool) {
	id := f.headers["id"]
	if id == "" {
		id = f.headers["message-id"]
	}
	c.stateMu.Lock()
	d, ok := c.unacked[id]
	if ok {
		delete(c.unacked, id)
	}
	c.stateMu.Unlock()
	if !ok {
		c.sendError("unknown message id")
		return
	}
	if ack {
		d.sub.queue.Ack(d.sub.cons, d.entry.ID)
	} else {
		// STOMP NACK is basic.nack with requeue in RabbitMQ.
		d.sub.queue.Release(d.sub.cons, d.entry.ID)
	}
	c.receipt(f)
}

func (c *conn) handleCommit(f *frame) {
	tx := f.headers["transaction"]
	frames, ok := c.tx[tx]
	if !ok {
		c.sendError("unknown transaction")
		return
	}
	for _, op := range frames {
		switch op.kind {
		case "ack", "nack":
			c.applyAck(&op.frame, op.kind == "ack")
		case "send":
			bf := op.frame
			exchange, key := mapDestination(bf.headers["destination"])
			msg, ferr := c.sendMessage(&bf, exchange, key)
			if ferr != nil {
				c.sendNamedError(ferr.message, ferr.body)
				return
			}
			if err := c.publish(exchange, key, msg); err != nil {
				c.sendError(err.Text)
				return
			}
		}
	}
	delete(c.tx, tx)
	c.receipt(f)
}

// CanDeliver implements broker.DeliverySink.
func (c *conn) CanDeliver(*broker.Consumer) bool {
	if c.closed.Load() {
		return false
	}
	if c.queued.Load() < writeHighWater {
		return true
	}
	c.congested.Store(true)
	// The writer may have drained meanwhile; it only wakes the queues when
	// it sees the flag, so check again.
	return c.queued.Load() < writeLowWater
}

const (
	writeHighWater = 4 << 20
	writeLowWater  = 1 << 20
)

// enqueue hands bytes to the writer.
func (c *conn) enqueue(b []byte) error {
	c.pendMu.Lock()
	if c.closed.Load() {
		c.pendMu.Unlock()
		return errors.New("stomp: closed")
	}
	c.pending = append(c.pending, b...)
	c.queued.Add(int64(len(b)))
	c.pendMu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
	return nil
}

// writer writes queued frames until the connection is cleaned up, then
// flushes what is left (an ERROR or RECEIPT sent just before closing).
func (c *conn) writer() {
	defer close(c.writerDone)
	for {
		select {
		case <-c.wake:
			if c.flushPending() != nil {
				_ = c.nc.Close()
				return
			}
		case <-c.done:
			_ = c.flushPending()
			return
		}
	}
}

func (c *conn) flushPending() error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	var spare []byte
	for {
		c.pendMu.Lock()
		buf := c.pending
		c.pending = spare[:0]
		c.pendMu.Unlock()
		if len(buf) == 0 {
			return nil
		}
		_, err := c.nc.Write(buf)
		if c.queued.Add(-int64(len(buf))) < writeLowWater && c.congested.Load() && c.congested.CompareAndSwap(true, false) {
			c.wakeQueues()
		}
		if err != nil {
			return err
		}
		if cap(buf) <= 1<<20 {
			spare = buf
		}
	}
}

// wakeQueues tells the queues of the connection's subscriptions that it can
// take deliveries again.
func (c *conn) wakeQueues() {
	c.stateMu.Lock()
	queues := make([]*broker.Queue, 0, len(c.subs))
	for _, s := range c.subs {
		queues = append(queues, s.queue)
	}
	c.stateMu.Unlock()
	for _, q := range queues {
		q.Notify()
	}
}

// Deliver implements broker.DeliverySink.
func (c *conn) Deliver(consumer *broker.Consumer, e model.Entry) error {
	c.stateMu.Lock()
	var sub *subscription
	for _, s := range c.subs {
		if s.cons == consumer {
			sub = s
			break
		}
	}
	c.stateMu.Unlock()
	if sub == nil {
		return errors.New("stomp: unknown subscription")
	}
	msgID := fmt.Sprintf("%s-%d", sub.id, e.ID)
	headers := messageHeaders(e.Message)
	headers["subscription"] = sub.id
	headers["message-id"] = msgID
	headers["destination"] = formatDestination(e.Message.Exchange, e.Message.RoutingKey)
	headers["redelivered"] = strconv.FormatBool(e.Redelivered)
	if sub.ackMode != "auto" {
		headers["ack"] = msgID
	}
	if err := c.writeFrame("MESSAGE", headers, e.Message.Body); err != nil {
		return err
	}
	if c.v.Tracing() {
		c.v.TraceDeliver(c.traceSource(), sub.queue.Name, e.Message, e.Redelivered)
	}
	if sub.ackMode == "auto" {
		sub.queue.Ack(consumer, e.ID)
	} else {
		c.stateMu.Lock()
		c.unacked[msgID] = &delivery{sub: sub, entry: e}
		c.stateMu.Unlock()
	}
	c.srv.Broker.Stats().Delivered.Add(1)
	return nil
}

// ConsumerCancelled removes a subscription when its queue disappears.
func (c *conn) ConsumerCancelled(consumer *broker.Consumer, tag string) {
	c.stateMu.Lock()
	sub := c.subs[tag]
	delete(c.subs, tag)
	c.stateMu.Unlock()
	if sub != nil {
		c.srv.Broker.UnregisterSubscription(sub.registryID)
	}
}

// topicCheck applies the user's topic permission to a routing or binding
// key on a topic exchange, as RabbitMQ's STOMP plugin does through its AMQP
// channel.
func (c *conn) topicCheck(exchange, key, action string) *broker.Error {
	a := c.srv.Broker.Auth()
	if !a.HasTopicPermissions(c.user, c.v.Name) {
		return nil
	}
	if ex, ok := c.v.Exchange(exchange); !ok || ex.Type != "topic" {
		return nil
	}
	ok, berr := a.CheckTopic(c.user, c.v.Name, exchange, key, action, nil)
	if ok {
		return nil
	}
	msg := fmt.Sprintf("%s access to topic '%s' in exchange '%s' in vhost '%s' refused for user '%s'", action, key, exchange, c.v.Name, c.user)
	if berr != nil {
		msg = berr.Describe(msg, 0)
	}
	return &broker.Error{Code: broker.CodeAccessRefused, Text: msg}
}

func (c *conn) allowed(kind, name, action string) bool {
	return c.srv.Broker.Auth().Can(c.user, c.v.Name, kind, name, action)
}

func (c *conn) receipt(f *frame) {
	if rid := f.headers["receipt"]; rid != "" {
		c.writeFrame("RECEIPT", map[string]string{"receipt-id": rid}, nil)
	}
}

func (c *conn) sendError(msg string) {
	c.writeFrame("ERROR", map[string]string{"message": msg, "content-type": "text/plain"}, []byte(msg))
}

func (c *conn) writeFrame(command string, headers map[string]string, body []byte) error {
	var b strings.Builder
	b.WriteString(command)
	b.WriteByte('\n')
	keys := make([]string, 0, len(headers))
	for k := range headers {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		b.WriteString(escapeHeader(k))
		b.WriteByte(':')
		b.WriteString(escapeHeader(headers[k]))
		b.WriteByte('\n')
	}
	if body != nil {
		b.WriteString("content-length:")
		b.WriteString(strconv.Itoa(len(body)))
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	b.Write(body)
	b.WriteByte(0)
	return c.enqueue([]byte(b.String()))
}

func escapeHeader(s string) string {
	s = strings.ReplaceAll(s, "\\", "\\\\")
	s = strings.ReplaceAll(s, "\n", "\\n")
	s = strings.ReplaceAll(s, "\r", "\\r")
	s = strings.ReplaceAll(s, ":", "\\c")
	return s
}

func unescapeHeader(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' || i+1 >= len(s) {
			b.WriteByte(s[i])
			continue
		}
		i++
		switch s[i] {
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 'c':
			b.WriteByte(':')
		case '\\':
			b.WriteByte('\\')
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func readFrame(br *bufio.Reader) (*frame, error) {
	var line string
	for {
		l, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		l = strings.TrimRight(l, "\r\n")
		if l != "" {
			line = l
			break
		}
		// A blank line is a heartbeat.
	}
	f := &frame{command: line, headers: make(map[string]string)}
	for {
		l, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		l = strings.TrimRight(l, "\r\n")
		if l == "" {
			break
		}
		k, v, ok := strings.Cut(l, ":")
		if !ok {
			return nil, fmt.Errorf("stomp: malformed header %q", l)
		}
		k = unescapeHeader(k)
		if _, dup := f.headers[k]; !dup {
			f.headers[k] = unescapeHeader(v) // a repeated header keeps its first value
		}
	}
	if cl, ok := f.headers["content-length"]; ok {
		n, err := strconv.Atoi(cl)
		if err != nil || n < 0 || n > 64<<20 {
			return nil, errors.New("stomp: invalid content-length")
		}
		f.body = make([]byte, n)
		if _, err := io.ReadFull(br, f.body); err != nil {
			return nil, err
		}
		end, err := br.ReadByte()
		if err != nil {
			return nil, err
		}
		if end != 0 {
			return nil, errors.New("stomp: missing frame terminator")
		}
	} else {
		body, err := br.ReadBytes(0)
		if err != nil {
			return nil, err
		}
		f.body = body[:len(body)-1]
	}
	return f, nil
}

func (c *conn) cleanup() {
	if c.closed.Swap(true) {
		return
	}
	close(c.done)
	c.stateMu.Lock()
	unacked := c.unacked
	c.unacked = make(map[string]*delivery)
	subs := c.subs
	c.subs = make(map[string]*subscription)
	c.stateMu.Unlock()
	for _, d := range unacked {
		d.sub.queue.Requeue(d.sub.cons, d.entry.ID)
	}
	for _, sub := range subs {
		c.srv.Broker.UnregisterSubscription(sub.registryID)
		sub.queue.RemoveConsumer(sub.cons)
	}
	if c.pid != "" {
		c.emitClosed(len(subs))
	}
	if c.v != nil {
		c.v.DeleteExclusive(fmt.Sprintf("stomp-%d", c.connID))
	}
	c.srv.Broker.UnregisterConnection(c.connID)
	// Let the writer flush a final ERROR or RECEIPT, but do not wait long
	// for a client that stopped reading.
	_ = c.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	<-c.writerDone
	_ = c.nc.Close()
}

// streamConsumer checks a subscription to a stream queue and reads its
// x-stream-offset, x-stream-filter, x-stream-match-unfiltered and x-priority
// headers, as RabbitMQ does. It reports whether the subscription may go on.
func (c *conn) streamConsumer(f *frame, q *broker.Queue, consumer *broker.Consumer) bool {
	where := fmt.Sprintf("stream queue '%s' in vhost '%s'", q.Name, c.v.Name)
	if consumer.Prefetch == 0 {
		c.sendNamedError("precondition_failed", "PRECONDITION_FAILED - consumer prefetch count is not set for "+where)
		return false
	}
	if consumer.NoAck {
		// RabbitMQ's AMQP channel closes the connection with 540.
		c.sendNamedError("Processing error", "Processing error")
		c.sendNamedError("AMQP channel died", "Reason: {shutdown,\n            {connection_closing,\n"+
			"                {server_initiated_close,540,\n"+
			"                    \"automatic acknowledgement not supported by "+where+"\"}}}")
		c.closing = true
		return false
	}
	args := model.Table{}
	if v, ok := f.headers["x-stream-offset"]; ok {
		switch {
		case v == "first" || v == "last" || v == "next":
			args["x-stream-offset"] = v
		case strings.HasPrefix(v, "offset="):
			if n, err := strconv.ParseInt(v[len("offset="):], 10, 64); err == nil {
				args["x-stream-offset"] = n
			}
		case strings.HasPrefix(v, "timestamp="):
			if n, err := strconv.ParseInt(v[len("timestamp="):], 10, 64); err == nil {
				args["x-stream-offset"] = time.Unix(n, 0)
			}
		}
	}
	if v, ok := f.headers["x-stream-filter"]; ok {
		var vals []any
		for _, s := range strings.Split(v, ",") {
			vals = append(vals, s)
		}
		args["x-stream-filter"] = vals
	}
	if v, ok := f.headers["x-stream-match-unfiltered"]; ok {
		args["x-stream-match-unfiltered"] = strings.EqualFold(v, "true")
	}
	if v, ok := f.headers["x-priority"]; ok {
		args["x-priority"] = v
	}
	spec, err := q.ParseStreamConsumerArgs(args)
	if err != nil {
		c.sendNamedError("precondition_failed", "PRECONDITION_FAILED - "+err.Text)
		return false
	}
	consumer.Stream = spec
	return true
}

func (c *conn) sendNamedError(message, body string) {
	c.writeFrame("ERROR", map[string]string{"message": message, "content-type": "text/plain",
		"version": "1.0,1.1,1.2"}, []byte(body))
}

// errorFrame is the message header and body of an ERROR frame.
type errorFrame struct{ message, body string }

// propertyHeaders are the SEND headers RabbitMQ turns into message
// properties; the other headers become message headers, except the frame
// headers below.
var propertyHeaders = map[string]bool{
	"content-type": true, "content-encoding": true, "persistent": true, "priority": true,
	"correlation-id": true, "reply-to": true, "expiration": true, "amqp-message-id": true,
	"timestamp": true, "type": true, "user-id": true, "app-id": true,
}

var frameHeaders = map[string]bool{
	"destination": true, "content-length": true, "transaction": true,
	"redelivered": true, "subscription": true, "ack": true,
}

// sendMessage converts a SEND frame to a message as RabbitMQ does.
func (c *conn) sendMessage(f *frame, exchange, key string) (*model.Message, *errorFrame) {
	h := f.headers
	if _, ok := h["message-id"]; ok {
		return nil, &errorFrame{"Invalid header", "'message-id' is not allowed on 'SEND'.\n"}
	}
	processing := &errorFrame{"Processing error", "Processing error"}
	p := model.Properties{
		ContentType: h["content-type"], ContentEncoding: h["content-encoding"],
		CorrelationID: h["correlation-id"], ReplyTo: h["reply-to"], Expiration: h["expiration"],
		MessageID: h["amqp-message-id"], Type: h["type"], UserID: h["user-id"], AppID: h["app-id"],
		Headers: model.Table{},
	}
	if h["persistent"] == "true" {
		p.DeliveryMode = 2
	}
	if v, ok := h["priority"]; ok {
		n, err := strconv.ParseUint(strings.TrimPrefix(v, "+"), 10, 8)
		if err != nil {
			return nil, processing
		}
		p.Priority = uint8(n)
	}
	if v, ok := h["timestamp"]; ok {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, processing
		}
		p.Timestamp = n
	}
	_, hasExpiry := h["expiration"]
	if err := broker.CheckPublishProperties(p.UserID, c.user,
		p.UserID != "" && c.srv.Broker.Auth().HasTag(c.user, "impersonator"), p.Expiration, hasExpiry); err != nil {
		return nil, &errorFrame{"precondition_failed", "PRECONDITION_FAILED - " + err.Text}
	}
	for k, v := range h {
		if !propertyHeaders[k] && !frameHeaders[k] {
			p.Headers[k] = v
		}
	}
	return &model.Message{Exchange: exchange, RoutingKey: key, Properties: p, Body: f.body}, nil
}

// messageHeaders are the MESSAGE headers of a message's properties and of
// its string and integer headers, as RabbitMQ sends them.
func messageHeaders(m *model.Message) map[string]string {
	out := map[string]string{}
	p := &m.Properties
	for k, v := range p.Headers {
		switch x := v.(type) {
		case string:
			out[k] = x
		case int32:
			out[k] = strconv.FormatInt(int64(x), 10)
		case int64:
			out[k] = strconv.FormatInt(x, 10)
		}
	}
	delete(out, "x-stomp-destination") // set by older versions
	set := func(k, v string) {
		if v != "" {
			out[k] = v
		}
	}
	set("content-type", p.ContentType)
	set("content-encoding", p.ContentEncoding)
	switch p.DeliveryMode {
	case 0:
	case 2:
		out["persistent"] = "true"
	default:
		out["persistent"] = strconv.Itoa(int(p.DeliveryMode))
	}
	if p.Priority != 0 {
		out["priority"] = strconv.Itoa(int(p.Priority))
	}
	set("correlation-id", p.CorrelationID)
	if p.ReplyTo != "" {
		if strings.HasPrefix(p.ReplyTo, "/") {
			out["reply-to"] = p.ReplyTo
		} else {
			out["reply-to"] = "/reply-queue/" + p.ReplyTo
		}
	}
	set("expiration", p.Expiration)
	set("amqp-message-id", p.MessageID)
	if p.Timestamp != 0 {
		out["timestamp"] = strconv.FormatInt(p.Timestamp, 10)
	}
	set("type", p.Type)
	set("user-id", p.UserID)
	set("app-id", p.AppID)
	return out
}

// formatDestination is the destination of a delivered message, built from
// its exchange and routing key like RabbitMQ's rabbit_routing_parser.
func formatDestination(exchange, key string) string {
	esc := strings.NewReplacer("%", "%25", "/", "%2F")
	switch {
	case exchange == "":
		return "/queue/" + esc.Replace(key)
	case exchange == "amq.topic":
		return "/topic/" + esc.Replace(key)
	case key == "":
		return "/exchange/" + esc.Replace(exchange)
	}
	return "/exchange/" + esc.Replace(exchange) + "/" + esc.Replace(key)
}
