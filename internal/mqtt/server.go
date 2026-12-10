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

	// clients holds the connection of each vhost and client identifier, so
	// a new connection takes the session over as in RabbitMQ.
	clientsMu sync.Mutex
	clients   map[string]*conn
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
		subs:        make(map[string]subscription),
		outbound:    make(map[uint16]*outMsg),
		inboundQoS2: make(map[uint16]bool),
		alias:       make(map[uint16]string),
		done:        make(chan struct{}),
		cleaned:     make(chan struct{}),
	}
	_ = nc.SetDeadline(time.Now().Add(15 * time.Second))
	if !c.connect() {
		nc.Close()
		return
	}
	_ = nc.SetDeadline(time.Time{})
	c.readLoop()
}

// subscription is a topic filter bound to one of the connection's queues.
type subscription struct {
	queue *broker.Queue
	tag   string
	topic string // the filter without its $share/group/ prefix
	regID string
}

// The limits RabbitMQ announces in CONNACK: topic aliases a client may use
// and mqtt.max_packet_size_authenticated.
const (
	topicAliasMaximum = 16
	maxPacketSize     = 16 << 20
)

// maxSessionExpiry is RabbitMQ's mqtt.max_session_expiry_interval_seconds
// default, which also applies to MQTT 3.1.1 persistent sessions.
const maxSessionExpiry = 86400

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
	cleaned  chan struct{} // closed once cleanup has finished
	connID   uint64
	throttle *broker.ConnThrottle

	v             *broker.VHost
	user          string
	clientID      string
	level         byte
	clean         bool
	sessionExpiry uint32
	keepAlive     uint16

	// persistent sessions keep their queues after the connection closes,
	// for expiry seconds (x-expires); assignedID means the server chose the
	// client identifier.
	persistent bool
	expiry     uint32
	assignedID bool

	queues      map[byte]*broker.Queue      // the session queues, by QoS
	consumers   map[string]*broker.Consumer // one per queue, by consumer tag
	subs        map[string]subscription     // by topic filter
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
		c.clientID = randomID()
		c.assignedID = true
		c.clean = true
	}
	// MQTT 3.1.1 sessions persist until clean session; MQTT 5 ones for the
	// session expiry interval. RabbitMQ caps both at a day.
	if level == 5 {
		c.persistent = c.sessionExpiry > 0
		c.expiry = min(c.sessionExpiry, maxSessionExpiry)
	} else {
		c.persistent = !c.clean
		if c.persistent {
			c.expiry = maxSessionExpiry
		}
	}
	if willFlag && willQoS == 2 && level == 5 {
		c.sendConnack(0, 0x9B) // QoS not supported: RabbitMQ's maximum is 1
		return false
	}
	willQoS = min(willQoS, 1)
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
	c.takeOver()
	if c.clean {
		c.deleteSession()
	}
	sessionPresent := false
	if !c.clean {
		sessionPresent = c.hasSession()
	}
	if !c.persistent {
		// A session that does not outlive the connection starts empty.
		c.deleteSession()
		sessionPresent = false
	}
	c.sendConnack(boolByte(sessionPresent), 0)
	if sessionPresent {
		c.resumeSession()
	}
	return true
}

// takeOver closes the connection that holds the same client identifier,
// sending MQTT 5 clients "session taken over", and registers this one.
func (c *conn) takeOver() {
	key := c.v.Name + "\x00" + c.clientID
	s := c.srv
	s.clientsMu.Lock()
	if s.clients == nil {
		s.clients = make(map[string]*conn)
	}
	old := s.clients[key]
	s.clients[key] = c
	s.clientsMu.Unlock()
	if old != nil && old != c {
		if old.level >= 5 {
			_ = old.writePacket(DISCONNECT<<4, []byte{0x8E, 0})
		}
		old.cleanup(false)
		select {
		case <-old.cleaned: // its session queues are settled
		case <-time.After(5 * time.Second):
		}
	}
}

func (c *conn) unregisterClient() {
	if c.v == nil {
		return
	}
	key := c.v.Name + "\x00" + c.clientID
	s := c.srv
	s.clientsMu.Lock()
	if s.clients[key] == c {
		delete(s.clients, key)
	}
	s.clientsMu.Unlock()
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
	b := make([]byte, 16) // 22 characters, like RabbitMQ's assigned identifiers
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
		// The properties RabbitMQ sends, in its order; refusals carry none.
		props := &writer{}
		if code == 0 {
			if c.assignedID {
				props.u8(propAssignedClientID)
				props.utf8(c.clientID)
			}
			props.u8(propSharedSubAvailable)
			props.u8(0)
			props.u8(propMaximumQoS)
			props.u8(1)
			props.u8(propSessionExpiry)
			props.u32(c.expiry)
			props.u8(propTopicAliasMaximum)
			props.u16(topicAliasMaximum)
			props.u8(propMaximumPacketSize)
			props.u32(maxPacketSize)
		}
		w.varint(uint32(len(props.b)))
		w.raw(props.b)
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
		// RabbitMQ supports QoS 1 at most: MQTT 5 clients are disconnected
		// with "QoS not supported", MQTT 3.1.1 publishes are downgraded.
		if c.level >= 5 {
			_ = c.writePacket(DISCONNECT<<4, []byte{0x9B, 0})
			c.cleanup(false)
			return
		}
		qos = 1
	}
	if !c.allowed("amq.topic", "write") || !c.topicAllowed(topic, "write") {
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

// allowed checks the user's configure, write or read permission on a
// resource of the vhost.
func (c *conn) allowed(resource, action string) bool {
	return c.v == nil || c.srv.Broker.Auth().Can(c.user, c.v.Name, resource, action)
}

// sessionQueue is the name RabbitMQ gives a session's queue for a QoS.
func (c *conn) sessionQueue(qos byte) string {
	return "mqtt-subscription-" + c.clientID + "qos" + string('0'+qos)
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
	qos = min(qos, 1) // RabbitMQ grants QoS 1 at most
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
	var name string
	if shared {
		name = "mqtt-shared-" + sanitize(group) + "-" + sanitize(topicFilter)
	} else {
		name = c.sessionQueue(qos)
	}
	q, ok := c.v.Queue(name)
	if !ok {
		// As in RabbitMQ: configure on the queue to declare it.
		if !c.allowed(name, "configure") {
			return c.subscribeFailure(0x87)
		}
		var err *broker.Error
		if shared {
			q, err = c.v.DeclareQueue(name, false, false, false, false, nil, "")
		} else {
			// Session queues are durable; they are exclusive when the
			// session ends with the connection, and expire otherwise. The
			// QoS 0 queue of such a session is RabbitMQ's
			// rabbit_mqtt_qos0_queue type.
			var args model.Table
			kind := ""
			if c.persistent {
				args = model.Table{"x-expires": int64(c.expiry) * 1000}
			} else if qos == 0 {
				kind = "rabbit_mqtt_qos0_queue"
			}
			q, err = c.v.DeclarePluginQueue(name, true, !c.persistent, args, c.owner(), kind)
		}
		if q == nil {
			return c.declareFailure(err)
		}
	}
	// Binding needs write on the queue and read on the exchange; consuming
	// read on the queue.
	if !c.allowed(name, "write") || !c.allowed("amq.topic", "read") || !c.allowed(name, "read") {
		return c.subscribeFailure(0x87)
	}
	c.stateMu.Lock()
	prev, had := c.subs[filter]
	c.stateMu.Unlock()
	if had && prev.queue != q {
		// A new QoS moves the subscription to the other queue.
		_ = c.v.UnbindQueue(prev.queue.Name, "amq.topic", amqpTopic(prev.topic), nil)
	}
	if err := c.v.BindQueue(q.Name, "amq.topic", amqpTopic(topicFilter), nil); err != nil {
		return c.subscribeFailure(0x80)
	}
	tag, err := c.consume(q, qos)
	if err != nil {
		return c.subscribeFailure(0x80)
	}
	sub := subscription{queue: q, tag: tag, topic: topicFilter, regID: prev.regID}
	if !had || prev.queue != q {
		if had {
			c.srv.Broker.UnregisterSubscription(prev.regID)
		}
		sub.regID = c.srv.Broker.RegisterSubscription(broker.SubscriptionInfo{
			Protocol: "MQTT", ConnectionID: c.connID, User: c.user,
			VHost: c.v.Name, Queue: q.Name, Destination: filter, ConsumerTag: tag,
		})
	}
	c.stateMu.Lock()
	c.subs[filter] = sub
	c.stateMu.Unlock()
	return qos
}

// owner is the exclusive owner of the session's queues: the client
// identifier, so the client's next connection may use them.
func (c *conn) owner() string {
	return "mqtt:" + c.clientID
}

// consume makes sure the connection consumes from q, delivering with qos,
// and returns the consumer tag.
func (c *conn) consume(q *broker.Queue, qos byte) (string, *broker.Error) {
	tag := "mqtt-" + q.Name + "-qos" + string('0'+qos)
	c.stateMu.Lock()
	_, ok := c.consumers[tag]
	c.stateMu.Unlock()
	if ok {
		return tag, nil
	}
	consumer := &broker.Consumer{
		Tag: tag, Queue: q, NoAck: false, Prefetch: c.srv.MaxInflight, Sink: c,
	}
	if err := q.AddConsumer(consumer); err != nil {
		return "", err
	}
	c.stateMu.Lock()
	c.consumers[tag] = consumer
	if !strings.HasPrefix(q.Name, "mqtt-shared-") {
		c.queues[qos] = q
	}
	c.stateMu.Unlock()
	consumer.Ready.Store(true)
	q.Notify()
	return tag, nil
}

// resumeSession consumes from the queues of a persistent session again and
// restores its subscriptions from their bindings, as RabbitMQ does when a
// client reconnects.
func (c *conn) resumeSession() {
	ex, ok := c.v.Exchange("amq.topic")
	if !ok {
		return
	}
	bindings := ex.Bindings()
	for _, qos := range []byte{0, 1} {
		q, ok := c.v.Queue(c.sessionQueue(qos))
		if !ok {
			continue
		}
		tag, err := c.consume(q, qos)
		if err != nil {
			continue
		}
		for _, b := range bindings {
			if b.DestinationType != "queue" || b.Destination != q.Name {
				continue
			}
			filter := mqttTopic(b.RoutingKey)
			id := c.srv.Broker.RegisterSubscription(broker.SubscriptionInfo{
				Protocol: "MQTT", ConnectionID: c.connID, User: c.user,
				VHost: c.v.Name, Queue: q.Name, Destination: filter, ConsumerTag: tag,
			})
			c.stateMu.Lock()
			c.subs[filter] = subscription{queue: q, tag: tag, topic: filter, regID: id}
			c.stateMu.Unlock()
		}
	}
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
		c.stateMu.Lock()
		sub, ok := c.subs[filter]
		delete(c.subs, filter)
		c.stateMu.Unlock()
		if !ok {
			continue
		}
		_ = c.v.UnbindQueue(sub.queue.Name, "amq.topic", amqpTopic(sub.topic), nil)
		c.srv.Broker.UnregisterSubscription(sub.regID)
		if strings.HasPrefix(sub.queue.Name, "mqtt-shared-") && !c.usesTag(sub.tag) {
			c.stopConsumer(sub.tag)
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

// usesTag reports whether a subscription still delivers through a consumer.
func (c *conn) usesTag(tag string) bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	for _, sub := range c.subs {
		if sub.tag == tag {
			return true
		}
	}
	return false
}

func (c *conn) stopConsumer(tag string) {
	c.stateMu.Lock()
	consumer := c.consumers[tag]
	delete(c.consumers, tag)
	c.stateMu.Unlock()
	if consumer != nil {
		consumer.Queue.RemoveConsumer(consumer)
	}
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
	var ids []string
	c.stateMu.Lock()
	delete(c.consumers, tag)
	for qos, q := range c.queues {
		if q == consumer.Queue {
			delete(c.queues, qos)
		}
	}
	for filter, sub := range c.subs {
		if sub.tag == tag {
			ids = append(ids, sub.regID)
			delete(c.subs, filter)
		}
	}
	c.stateMu.Unlock()
	for _, id := range ids {
		c.srv.Broker.UnregisterSubscription(id)
	}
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
	defer close(c.cleaned)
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
	subs := c.subs
	c.consumers = make(map[string]*broker.Consumer)
	c.subs = make(map[string]subscription)
	c.queues = make(map[byte]*broker.Queue)
	c.stateMu.Unlock()
	for _, sub := range subs {
		c.srv.Broker.UnregisterSubscription(sub.regID)
	}
	for _, consumer := range consumers {
		consumer.Queue.RemoveConsumer(consumer)
	}
	if !c.persistent && c.v != nil {
		c.deleteSession()
	}
	c.unregisterClient()
	if !graceful && c.will != nil && c.v != nil {
		if c.willRetain {
			c.retain(c.willTopic, c.will, c.willQoS)
		}
		_, _ = c.v.Publish("amq.topic", amqpTopic(c.willTopic), c.will)
	}
	c.srv.Broker.UnregisterConnection(c.connID)
	_ = c.nc.Close()
}

// sessionQueues are the names of the session's queues, with those of
// earlier BunnyMQ versions.
func (c *conn) sessionQueues() []string {
	legacy := "mqtt-subscription-" + sanitize(c.clientID) + "-qos"
	return []string{c.sessionQueue(0), c.sessionQueue(1), legacy + "0", legacy + "1", legacy + "2"}
}

func (c *conn) deleteSession() {
	for _, name := range c.sessionQueues() {
		if _, ok := c.v.Queue(name); ok {
			_ = c.v.DeleteQueue(name, false, false)
		}
	}
}

func (c *conn) hasSession() bool {
	for _, name := range c.sessionQueues()[:2] {
		if _, ok := c.v.Queue(name); ok {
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
