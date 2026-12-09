// Package mqtt implements an MQTT 3.1.1/5.0 server backed by the BunnyMQ core.
package mqtt

import (
	"bufio"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Server serves MQTT connections.
type Server struct {
	Broker      *broker.Broker
	VHost       string
	Version     string
	Log         *slog.Logger
	MaxInflight int
}

// Serve handles one MQTT connection.
func (s *Server) Serve(nc net.Conn, br *bufio.Reader) {
	if s.MaxInflight <= 0 {
		s.MaxInflight = 100
	}
	c := &conn{
		srv: s, nc: nc, br: br,
		bw:          bufio.NewWriterSize(nc, 16<<10),
		throttle:    broker.NewConnThrottle(),
		queues:      make(map[byte]*broker.Queue),
		consumers:   make(map[string]*broker.Consumer),
		filters:     make(map[string]string),
		subIDs:      make(map[string]string),
		outbound:    make(map[uint16]*outMsg),
		inboundQoS2: make(map[uint16]bool),
		alias:       make(map[uint16]string),
		done:        make(chan struct{}),
	}
	_ = nc.SetDeadline(time.Now().Add(15 * time.Second))
	if !c.connect() {
		nc.Close()
		return
	}
	_ = nc.SetDeadline(time.Time{})
	c.readLoop()
}

type outMsg struct {
	consumer *broker.Consumer
	entry    model.Entry
	qos      byte
	phase    byte // 0=publish sent, 1=pubrel sent
}

type conn struct {
	srv *Server
	nc  net.Conn
	br  *bufio.Reader
	bw  *bufio.Writer

	writeMu  sync.Mutex
	stateMu  sync.Mutex
	closed   atomic.Bool
	done     chan struct{}
	connID   uint64
	throttle *broker.ConnThrottle

	v             *broker.VHost
	user          string
	clientID      string
	level         byte
	clean         bool
	sessionExpiry uint32
	keepAlive     uint16

	queues      map[byte]*broker.Queue
	consumers   map[string]*broker.Consumer
	filters     map[string]string
	subIDs      map[string]string
	outbound    map[uint16]*outMsg
	inboundQoS2 map[uint16]bool
	nextPacket  uint16
	alias       map[uint16]string
	aliasNext   uint16

	will       *model.Message
	willTopic  string
	willQoS    byte
	willRetain bool
	graceful   bool
}

func (c *conn) connect() bool {
	h, payload, err := readPacket(c.br)
	if err != nil || h>>4 != CONNECT {
		return false
	}
	_ = h
	r := &reader{b: payload}
	proto := r.utf8()
	level := r.u8()
	flags := r.u8()
	keepAlive := r.u16()
	if r.err != nil || proto != "MQTT" || (level != 4 && level != 5) {
		c.sendConnack(1, 1)
		return false
	}
	c.level = level
	c.keepAlive = keepAlive
	c.clean = flags&0x02 != 0
	willFlag := flags&0x04 != 0
	willQoS := (flags >> 3) & 3
	willRetain := flags&0x20 != 0
	usernameFlag := flags&0x80 != 0
	passwordFlag := flags&0x40 != 0

	props := parseProperties(r, level)
	c.sessionExpiry = propU32(props, propSessionExpiry)
	c.clientID = r.utf8()
	if c.clientID == "" {
		c.clientID = "mqtt-" + randomID()
		c.clean = true
	}
	if willFlag {
		willProps := parseProperties(r, level)
		c.willTopic = r.utf8()
		willPayload := r.binaryData()
		c.willQoS = willQoS
		c.willRetain = willRetain
		c.will = newMessage(c.willTopic, willPayload, willQoS, willProps, time.Now())
	}
	username := ""
	password := ""
	if usernameFlag {
		username = r.utf8()
	}
	if passwordFlag {
		password = string(r.binaryData())
	}
	if r.err != nil {
		c.sendConnack(2, 0x81)
		return false
	}
	if username == "" {
		username = "guest"
	}
	if password == "" {
		password = "guest"
	}
	if !c.srv.Broker.Auth().Authenticate(username, password, c.nc.RemoteAddr()) {
		if level == 5 {
			c.sendConnack(0, 0x86)
		} else {
			c.sendConnack(0, 4)
		}
		return false
	}
	vhost := c.srv.VHost
	if vhost == "" {
		vhost = "/"
	}
	v, ok := c.srv.Broker.VHost(vhost)
	if !ok || !c.srv.Broker.Auth().HasVHost(username, vhost) {
		c.sendConnack(0, 5)
		return false
	}
	c.v = v
	c.user = username
	// Like RabbitMQ, the vhost and user connection limits are checked
	// before the session is touched, and refused with "quota exceeded".
	id, lerr := c.srv.Broker.AdmitConnection(broker.ConnectionInfo{
		Protocol: "MQTT " + versionString(level), Remote: c.nc.RemoteAddr().String(),
		User: username, VHost: vhost, State: "running", Blocked: c.throttle.Blocked,
		Local: c.nc.LocalAddr().String(), Close: func(string) { c.throttle.Kill(); _ = c.nc.Close() },
		Details: map[string]any{
			"client_id": c.clientID, "clean_session": c.clean,
			"session_expiry": c.sessionExpiry, "keep_alive": c.keepAlive,
			"mqtt_version": versionString(level),
		},
	})
	if lerr != nil {
		if level == 5 {
			c.sendConnack(0, 0x97)
		} else {
			c.sendConnack(0, 5)
		}
		return false
	}
	c.connID = id
	if c.clean {
		c.deleteSession()
	}
	sessionPresent := false
	if !c.clean {
		sessionPresent = c.hasSession()
	}
	c.sendConnack(boolByte(sessionPresent), 0)
	return true
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

func versionString(level byte) string {
	if level == 5 {
		return "5.0"
	}
	return "3.1.1"
}

func randomID() string {
	b := make([]byte, 9)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

func (c *conn) writePacket(header byte, payload []byte) error {
	pkt := encodePacket(header, payload)
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return errors.New("mqtt: connection closed")
	}
	if _, err := c.bw.Write(pkt); err != nil {
		return err
	}
	return c.bw.Flush()
}

func (c *conn) sendConnack(sessionPresent byte, code byte) {
	w := &writer{}
	w.u8(sessionPresent)
	w.u8(code)
	if c.level >= 5 {
		if c.clientID != "" && strings.HasPrefix(c.clientID, "mqtt-") {
			// Let clients know the generated identifier.
			props := &writer{}
			props.u8(propAssignedClientID)
			props.utf8(c.clientID)
			w.varint(uint32(len(props.b)))
			w.raw(props.b)
		} else {
			w.varint(0)
		}
	}
	_ = c.writePacket(CONNACK<<4, w.b)
}

func (c *conn) readLoop() {
	for {
		if c.keepAlive > 0 {
			_ = c.nc.SetReadDeadline(time.Now().Add(time.Duration(c.keepAlive) * 1500 * time.Millisecond))
		}
		h, payload, err := readPacket(c.br)
		if err != nil {
			c.cleanup(false)
			return
		}
		switch h >> 4 {
		case PUBLISH:
			c.handlePublish(h, payload)
			if !c.throttle.Wait(c.srv.Broker.Alarms()) {
				c.cleanup(false)
				return
			}
		case PUBACK:
			c.handlePuback(payload)
		case PUBREC:
			c.handlePubrec(payload)
		case PUBREL:
			c.handlePubrel(payload)
		case PUBCOMP:
			c.handlePubcomp(payload)
		case SUBSCRIBE:
			c.handleSubscribe(payload)
		case UNSUBSCRIBE:
			c.handleUnsubscribe(payload)
		case PINGREQ:
			_ = c.writePacket(PINGRESP<<4, nil)
		case DISCONNECT:
			c.graceful = true
			c.cleanup(true)
			return
		default:
			c.cleanup(false)
			return
		}
	}
}

func (c *conn) handlePublish(h byte, payload []byte) {
	qos := (h >> 1) & 3
	retain := h&1 != 0
	r := &reader{b: payload}
	topic := r.utf8()
	var packetID uint16
	if qos > 0 {
		packetID = r.u16()
	}
	props := parseProperties(r, c.level)
	body := r.rest()
	if r.err != nil {
		c.cleanup(false)
		return
	}
	if alias := propU16(props, propTopicAlias); alias > 0 {
		if topic == "" {
			topic = c.alias[alias]
		} else {
			c.alias[alias] = topic
		}
	}
	if topic == "" {
		c.cleanup(false)
		return
	}
	if qos == 2 {
		c.stateMu.Lock()
		dup := c.inboundQoS2[packetID]
		if !dup {
			c.inboundQoS2[packetID] = true
		}
		c.stateMu.Unlock()
		if dup {
			c.sendAck(PUBREC, packetID, 0)
			return
		}
	}
	if !c.topicAllowed(topic, "write") {
		// RabbitMQ's default (mqtt.disconnect_on_unauthorized) closes the
		// connection on a refused publish, whatever its QoS.
		c.cleanup(false)
		return
	}
	msg := newMessage(topic, body, qos, props, time.Now())
	if retain && c.v != nil {
		c.retain(topic, msg, qos)
	}
	routed := 0
	if c.v != nil {
		routed, _ = c.v.Publish("amq.topic", amqpTopic(topic), msg)
	}
	switch qos {
	case 1:
		// MQTT 5: "no matching subscribers" when no queue got the message,
		// as RabbitMQ answers.
		reason := byte(0)
		if routed == 0 {
			reason = 0x10
		}
		c.sendAck(PUBACK, packetID, reason)
	case 2:
		c.sendAck(PUBREC, packetID, 0)
	}
}

func (c *conn) sendAck(typ byte, packetID uint16, reason byte) {
	w := &writer{}
	w.u16(packetID)
	if c.level >= 5 {
		w.u8(reason)
		w.varint(0)
	}
	_ = c.writePacket(typ<<4, w.b)
}

func (c *conn) handlePuback(payload []byte) {
	r := &reader{b: payload}
	id := r.u16()
	c.stateMu.Lock()
	m, ok := c.outbound[id]
	delete(c.outbound, id)
	c.stateMu.Unlock()
	if ok {
		c.ackMessage(m)
	}
}

func (c *conn) handlePubrec(payload []byte) {
	r := &reader{b: payload}
	id := r.u16()
	c.stateMu.Lock()
	m, ok := c.outbound[id]
	if ok {
		m.phase = 1
	}
	c.stateMu.Unlock()
	if ok {
		w := &writer{}
		w.u16(id)
		if c.level >= 5 {
			w.u8(0)
			w.varint(0)
		}
		_ = c.writePacket(PUBREL<<4|0x02, w.b)
	}
}

func (c *conn) handlePubrel(payload []byte) {
	r := &reader{b: payload}
	id := r.u16()
	c.stateMu.Lock()
	delete(c.inboundQoS2, id)
	c.stateMu.Unlock()
	c.sendAck(PUBCOMP, id, 0)
}

func (c *conn) handlePubcomp(payload []byte) {
	r := &reader{b: payload}
	id := r.u16()
	c.stateMu.Lock()
	m, ok := c.outbound[id]
	delete(c.outbound, id)
	c.stateMu.Unlock()
	if ok {
		c.ackMessage(m)
	}
}

func (c *conn) ackMessage(m *outMsg) {
	if m.consumer != nil && m.consumer.Queue != nil {
		m.consumer.Queue.Ack(m.consumer, m.entry.ID)
		c.srv.Broker.Stats().Acked.Add(1)
	}
}

func (c *conn) handleSubscribe(payload []byte) {
	r := &reader{b: payload}
	packetID := r.u16()
	_ = parseProperties(r, c.level)
	type sub struct {
		filter string
		qos    byte
	}
	var subs []sub
	for r.remain() > 0 {
		filter := r.utf8()
		opts := r.u8()
		subs = append(subs, sub{filter: filter, qos: opts & 3})
	}
	if r.err != nil {
		c.cleanup(false)
		return
	}
	// As in RabbitMQ, once a subscription fails the following ones fail
	// with the same reason code, retained messages are not sent and the
	// connection is closed after the SUBACK.
	codes := make([]byte, 0, len(subs))
	failed := byte(0)
	for _, s := range subs {
		if failed != 0 {
			codes = append(codes, failed)
			continue
		}
		if code := c.subscribe(s.filter, s.qos); code < 0x80 {
			codes = append(codes, code)
		} else {
			failed = code
			codes = append(codes, code)
		}
	}
	w := &writer{}
	w.u16(packetID)
	if c.level >= 5 {
		w.varint(0)
	}
	w.raw(codes)
	_ = c.writePacket(SUBACK<<4, w.b)
	if failed != 0 {
		c.cleanup(false)
		return
	}
	for _, s := range subs {
		c.sendRetained(s.filter, s.qos)
	}
}

// topicAllowed checks the user's topic permission on amq.topic for an MQTT
// topic or topic filter, translated to its routing key as RabbitMQ does;
// {client_id} is available besides {username} and {vhost}.
func (c *conn) topicAllowed(topic, action string) bool {
	if c.v == nil {
		return true
	}
	a := c.srv.Broker.Auth()
	if !a.HasTopicPermissions(c.user, c.v.Name) {
		return true
	}
	return a.CanTopic(c.user, c.v.Name, "amq.topic", amqpTopic(topic), action, map[string]string{"client_id": c.clientID})
}

// subscribeFailure is the SUBACK reason code of a failed subscription.
func (c *conn) subscribeFailure(code byte) byte {
	if c.level >= 5 {
		return code
	}
	return 0x80
}

// subscribe creates a subscription and returns its SUBACK reason code: the
// granted QoS, or a failure (0x80 and above).
func (c *conn) subscribe(filter string, qos byte) byte {
	shared := false
	group := ""
	topicFilter := filter
	if strings.HasPrefix(filter, "$share/") {
		parts := strings.SplitN(strings.TrimPrefix(filter, "$share/"), "/", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return c.subscribeFailure(0x80)
		}
		shared = true
		group = parts[0]
		topicFilter = parts[1]
	}
	if !c.topicAllowed(topicFilter, "read") {
		return c.subscribeFailure(0x87)
	}
	var q *broker.Queue
	if shared {
		name := "mqtt-shared-" + sanitize(group) + "-" + sanitize(topicFilter)
		var err *broker.Error
		q, err = c.v.DeclareQueue(name, false, false, false, false, nil, "")
		if q == nil {
			return c.declareFailure(err)
		}
	} else {
		var ok bool
		q = c.queues[qos]
		if q == nil {
			name := "mqtt-subscription-" + sanitize(c.clientID) + "-qos" + string('0'+qos)
			durable := !c.clean && c.sessionExpiry > 0
			q, ok = c.v.Queue(name)
			if !ok {
				var err *broker.Error
				q, err = c.v.DeclareQueue(name, false, durable, false, false, nil, "")
				if q == nil {
					return c.declareFailure(err)
				}
			}
			c.queues[qos] = q
		}
	}
	if err := c.v.BindQueue(q.Name, "amq.topic", amqpTopic(topicFilter), nil); err != nil {
		return c.subscribeFailure(0x80)
	}
	tag := "mqtt-" + sanitize(c.clientID) + "-" + sanitize(topicFilter) + "-qos" + string('0'+qos)
	if _, ok := c.consumers[tag]; ok {
		return qos
	}
	consumer := &broker.Consumer{
		Tag: tag, Queue: q, NoAck: false, Prefetch: c.srv.MaxInflight, Sink: c,
	}
	if err := q.AddConsumer(consumer); err != nil {
		return c.subscribeFailure(0x80)
	}
	c.consumers[tag] = consumer
	c.filters[tag] = topicFilter
	c.subIDs[tag] = c.srv.Broker.RegisterSubscription(broker.SubscriptionInfo{
		Protocol: "MQTT", ConnectionID: c.connID, User: c.user,
		VHost: c.v.Name, Queue: q.Name, Destination: filter, ConsumerTag: tag,
	})
	consumer.Ready.Store(true)
	q.Notify()
	return qos
}

// declareFailure is the SUBACK reason code of a subscription whose queue
// cannot be declared: "quota exceeded" for the vhost queue limit.
func (c *conn) declareFailure(err *broker.Error) byte {
	if err != nil && err.LimitExceeded {
		return c.subscribeFailure(0x97)
	}
	return c.subscribeFailure(0x80)
}

func (c *conn) handleUnsubscribe(payload []byte) {
	r := &reader{b: payload}
	packetID := r.u16()
	_ = parseProperties(r, c.level)
	var filters []string
	for r.remain() > 0 {
		filters = append(filters, r.utf8())
	}
	if r.err != nil {
		c.cleanup(false)
		return
	}
	for _, filter := range filters {
		topicFilter := filter
		if strings.HasPrefix(filter, "$share/") {
			parts := strings.SplitN(strings.TrimPrefix(filter, "$share/"), "/", 2)
			if len(parts) == 2 {
				topicFilter = parts[1]
			}
		}
		for tag, consumer := range c.consumers {
			if c.filters[tag] == topicFilter {
				_ = c.v.UnbindQueue(consumer.Queue.Name, "amq.topic", amqpTopic(topicFilter), nil)
				consumer.Queue.RemoveConsumer(consumer)
				c.srv.Broker.UnregisterSubscription(c.subIDs[tag])
				delete(c.subIDs, tag)
				delete(c.consumers, tag)
				delete(c.filters, tag)
			}
		}
	}
	w := &writer{}
	w.u16(packetID)
	if c.level >= 5 {
		w.varint(0)
		for range filters {
			w.u8(0)
		}
	}
	_ = c.writePacket(UNSUBACK<<4, w.b)
}

func sanitize(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := b.String()
	if len(out) > 64 {
		out = out[:64]
	}
	if out == "" {
		out = "client"
	}
	return out
}

// sendRetained sends the message retained for a subscription's topic. As
// in RabbitMQ, retained messages are looked up by exact topic: a filter
// with wildcards gets none.
func (c *conn) sendRetained(filter string, qos byte) {
	for _, rm := range c.v.RetainedMessages(func(topic string) bool { return topic == filter }) {
		q := qos
		if rm.QoS < q {
			q = rm.QoS
		}
		_ = c.sendPublish(rm.Topic, rm.Message, q, true)
	}
}

// retain keeps msg as the topic's retained message, in the vhost's
// persistent retained message store.
func (c *conn) retain(topic string, msg *model.Message, qos byte) {
	var expires time.Time
	if msg.MQTT != nil && msg.MQTT.Expiry >= 0 {
		expires = time.UnixMilli(msg.MQTT.Published).Add(time.Duration(msg.MQTT.Expiry) * time.Second)
	}
	if qos > 1 {
		qos = 1
	}
	if err := c.v.SetRetained(topic, msg, qos, expires); err != nil && c.srv.Log != nil {
		c.srv.Log.Warn("cannot retain MQTT message", "topic", topic, "error", err)
	}
}

func (c *conn) sendPublish(topic string, msg *model.Message, qos byte, retain bool) error {
	var packetID uint16
	if qos > 0 {
		c.stateMu.Lock()
		c.nextPacket++
		if c.nextPacket == 0 {
			c.nextPacket = 1
		}
		packetID = c.nextPacket
		c.stateMu.Unlock()
	}
	w := &writer{}
	w.utf8(topic)
	if qos > 0 {
		w.u16(packetID)
	}
	writeProperties(w, c.level, deliveryProperties(msg, time.Now()))
	w.raw(msg.Body)
	header := byte(PUBLISH<<4) | (qos << 1)
	if retain {
		header |= 1
	}
	if err := c.writePacket(header, w.b); err != nil {
		return err
	}
	if qos > 0 {
		c.stateMu.Lock()
		c.outbound[packetID] = &outMsg{qos: qos}
		c.stateMu.Unlock()
	}
	return nil
}

// CanDeliver implements broker.DeliverySink.
func (c *conn) CanDeliver(*broker.Consumer) bool {
	if c.closed.Load() {
		return false
	}
	c.stateMu.Lock()
	n := len(c.outbound)
	c.stateMu.Unlock()
	return n < c.srv.MaxInflight
}

// Deliver implements broker.DeliverySink.
func (c *conn) Deliver(consumer *broker.Consumer, e model.Entry) error {
	if c.closed.Load() {
		return errors.New("mqtt: closed")
	}
	qos := consumerQoS(consumer.Tag)
	if !e.Message.Persistent() {
		qos = 0 // the effective QoS is at most the message's
	}
	packetID := uint16(0)
	if qos > 0 {
		c.nextPacket++
		if c.nextPacket == 0 {
			c.nextPacket = 1
		}
		packetID = c.nextPacket
	}
	topic := mqttTopic(e.Message.RoutingKey)
	w := &writer{}
	w.utf8(topic)
	if qos > 0 {
		w.u16(packetID)
	}
	writeProperties(w, c.level, deliveryProperties(e.Message, time.Now()))
	w.raw(e.Message.Body)
	header := byte(PUBLISH<<4) | (qos << 1)
	if err := c.writePacket(header, w.b); err != nil {
		return err
	}
	if qos == 0 {
		consumer.Queue.Ack(consumer, e.ID)
		c.srv.Broker.Stats().Acked.Add(1)
		return nil
	}
	c.stateMu.Lock()
	c.outbound[packetID] = &outMsg{consumer: consumer, entry: e, qos: qos}
	c.stateMu.Unlock()
	c.srv.Broker.Stats().Delivered.Add(1)
	return nil
}

// ConsumerCancelled implements the optional queue callback.
func (c *conn) ConsumerCancelled(consumer *broker.Consumer, tag string) {
	c.stateMu.Lock()
	delete(c.consumers, tag)
	delete(c.filters, tag)
	id := c.subIDs[tag]
	delete(c.subIDs, tag)
	c.stateMu.Unlock()
	c.srv.Broker.UnregisterSubscription(id)
}

func consumerQoS(tag string) byte {
	i := strings.LastIndex(tag, "qos")
	if i < 0 || i+3 >= len(tag) {
		return 0
	}
	switch tag[i+3] {
	case '0':
		return 0
	case '1':
		return 1
	case '2':
		return 2
	}
	return 0
}

func (c *conn) cleanup(graceful bool) {
	if c.closed.Swap(true) {
		return
	}
	close(c.done)
	// Requeue any QoS 1/2 delivery that was not acknowledged.
	c.stateMu.Lock()
	outbound := c.outbound
	c.outbound = make(map[uint16]*outMsg)
	c.stateMu.Unlock()
	for _, m := range outbound {
		if m.consumer != nil && m.consumer.Queue != nil {
			m.consumer.Queue.Requeue(m.consumer, m.entry.ID)
		}
	}
	c.stateMu.Lock()
	consumers := c.consumers
	subIDs := c.subIDs
	c.consumers = make(map[string]*broker.Consumer)
	c.filters = make(map[string]string)
	c.subIDs = make(map[string]string)
	c.stateMu.Unlock()
	for _, id := range subIDs {
		c.srv.Broker.UnregisterSubscription(id)
	}
	for _, consumer := range consumers {
		consumer.Queue.RemoveConsumer(consumer)
	}
	if c.clean {
		c.deleteSession()
	}
	if !graceful && c.will != nil && c.v != nil {
		if c.willRetain {
			c.retain(c.willTopic, c.will, c.willQoS)
		}
		_, _ = c.v.Publish("amq.topic", amqpTopic(c.willTopic), c.will)
	}
	c.srv.Broker.UnregisterConnection(c.connID)
	_ = c.nc.Close()
}

func (c *conn) deleteSession() {
	prefix := "mqtt-subscription-" + sanitize(c.clientID) + "-"
	for _, q := range c.v.Queues() {
		if strings.HasPrefix(q.Name, prefix) {
			_ = c.v.DeleteQueue(q.Name, false, false)
		}
	}
}

func (c *conn) hasSession() bool {
	prefix := "mqtt-subscription-" + sanitize(c.clientID) + "-"
	for _, q := range c.v.Queues() {
		if strings.HasPrefix(q.Name, prefix) {
			return true
		}
	}
	return false
}

func topicMatch(pattern, topic string) bool {
	p := strings.Split(pattern, "/")
	t := strings.Split(topic, "/")
	dp := make([][]bool, len(p)+1)
	for i := range dp {
		dp[i] = make([]bool, len(t)+1)
	}
	dp[0][0] = true
	for i := 1; i <= len(p); i++ {
		if p[i-1] == "#" {
			dp[i][0] = dp[i-1][0]
		}
	}
	for i := 1; i <= len(p); i++ {
		for j := 1; j <= len(t); j++ {
			switch p[i-1] {
			case "#":
				dp[i][j] = dp[i-1][j] || dp[i][j-1]
			case "+":
				dp[i][j] = dp[i-1][j-1]
			default:
				dp[i][j] = dp[i-1][j-1] && p[i-1] == t[j-1]
			}
		}
	}
	return dp[len(p)][len(t)]
}

var _ = fmt.Sprintf
