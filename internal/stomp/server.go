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
	throttle     *broker.ConnThrottle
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
	if !c.srv.Broker.Auth().Authenticate(login, passcode, c.nc.RemoteAddr()) {
		c.sendError("access refused")
		return false
	}
	vhost := c.srv.VHost
	if vhost == "" {
		vhost = "/"
	}
	v, ok := c.srv.Broker.VHost(vhost)
	if !ok || !c.srv.Broker.Auth().HasVHost(login, vhost) {
		c.sendError("virtual host not found")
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
		Protocol: "STOMP", Remote: c.nc.RemoteAddr().String(),
		User: login, VHost: vhost, State: "running",
		Local: c.nc.LocalAddr().String(), Close: c.forceClose, Blocked: c.throttle.Blocked,
		Details: map[string]any{"session_id": c.id, "accept_version": f.headers["accept-version"]},
	})
	if lerr != nil {
		c.sendError(lerr.Error())
		return false
	}
	c.connID = id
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
	if !c.allowed(exchangeOrKey(exchange, key), "write") {
		c.sendError("access refused")
		return
	}
	if err := c.topicCheck(exchange, key, "write"); err != nil {
		c.sendError(err.Text)
		return
	}
	props := model.Properties{Headers: model.Table{}, ContentType: f.headers["content-type"]}
	if strings.EqualFold(f.headers["persistent"], "true") || f.headers["delivery-mode"] == "2" {
		props.DeliveryMode = 2
	}
	for k, v := range f.headers {
		switch k {
		case "destination", "content-type", "content-length", "receipt", "transaction", "persistent", "delivery-mode":
			continue
		}
		props.Headers[k] = v
	}
	props.Headers["x-stomp-destination"] = f.headers["destination"]
	msg := &model.Message{Exchange: exchange, RoutingKey: key, Properties: props, Body: f.body}
	if tx := f.headers["transaction"]; tx != "" {
		c.tx[tx] = append(c.tx[tx], txOp{kind: "send", frame: *f})
		return
	}
	if _, err := c.v.Publish(exchange, key, msg); err != nil {
		c.sendError(err.Text)
		return
	}
	c.receipt(f)
}

func exchangeOrKey(exchange, key string) string {
	if exchange == "" {
		return key
	}
	return exchange
}

func (c *conn) handleSubscribe(f *frame) {
	id := f.headers["id"]
	dest := f.headers["destination"]
	if id == "" || dest == "" {
		c.sendError("missing id or destination")
		return
	}
	if !c.allowed(dest, "read") {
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
	if err := q.AddConsumer(consumer); err != nil {
		c.sendError(err.Text)
		return
	}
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
	durable := f.headers["durable"] == "true"
	autoDelete := f.headers["auto-delete"] == "true"
	exclusive := f.headers["exclusive"] == "true"
	switch {
	case strings.HasPrefix(dest, "/topic/"), strings.HasPrefix(dest, "/exchange/"):
		autoDelete = true
	case strings.HasPrefix(dest, "/queue/"):
		// respect headers
	}
	q, err := c.v.DeclareQueue(name, false, durable, exclusive, autoDelete, nil, fmt.Sprintf("stomp-%d", c.connID))
	if err != nil {
		return nil, err
	}
	if exchange != "" {
		if err := c.v.BindQueue(name, exchange, key, nil); err != nil {
			return nil, err
		}
	}
	return q, nil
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
			props := model.Properties{Headers: model.Table{}, ContentType: bf.headers["content-type"]}
			if bf.headers["persistent"] == "true" || bf.headers["delivery-mode"] == "2" {
				props.DeliveryMode = 2
			}
			props.Headers["x-stomp-destination"] = bf.headers["destination"]
			msg := &model.Message{Exchange: exchange, RoutingKey: key, Properties: props, Body: bf.body}
			if _, err := c.v.Publish(exchange, key, msg); err != nil {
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
	dest := sub.dest
	if d, ok := e.Message.Properties.Headers["x-stomp-destination"].(string); ok && d != "" {
		dest = d
	}
	headers := map[string]string{
		"subscription": sub.id, "message-id": msgID,
		"destination": dest, "content-type": e.Message.Properties.ContentType,
	}
	if sub.ackMode != "auto" {
		headers["ack"] = msgID
	}
	if err := c.writeFrame("MESSAGE", headers, e.Message.Body); err != nil {
		return err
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
	if a.CanTopic(c.user, c.v.Name, exchange, key, action, nil) {
		return nil
	}
	return &broker.Error{Code: broker.CodeAccessRefused, Text: fmt.Sprintf("%s access to topic '%s' in exchange '%s' in vhost '%s' refused for user '%s'", action, key, exchange, c.v.Name, c.user)}
}

func (c *conn) allowed(resource, action string) bool {
	return c.srv.Broker.Auth().Can(c.user, c.v.Name, resource, action)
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
		f.headers[unescapeHeader(k)] = unescapeHeader(v)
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
