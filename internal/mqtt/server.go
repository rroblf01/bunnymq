// Package mqtt implements an MQTT 3.1/3.1.1/5.0 server backed by the BunnyMQ core.
package mqtt

import (
	"bufio"
	"cmp"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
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
	// MaxSessionExpiry caps session expiry intervals in seconds (a day
	// when zero).
	MaxSessionExpiry uint32
	// IgnoreColonsInUsername is mqtt.ignore_colons_in_username: usernames
	// do not select a vhost.
	IgnoreColonsInUsername bool
	// MailboxSoftLimit is mqtt.mailbox_soft_limit: a QoS 0 session queue
	// drops its oldest messages beyond it while the client does not keep up
	// (0 never drops).
	MailboxSoftLimit int

	// clients holds the connection of each vhost and client identifier, so
	// a new connection takes the session over as in RabbitMQ.
	clientsMu sync.Mutex
	clients   map[string]*conn
}

// Serve handles one MQTT connection.
func (s *Server) Serve(nc net.Conn, br *bufio.Reader) {
	if s.MaxInflight <= 0 {
		s.MaxInflight = 10 // RabbitMQ's mqtt.prefetch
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
	opts  subOptions
}

// subOptions are an MQTT 5 subscription's options, kept like RabbitMQ in
// the binding's x-mqtt-subscription-opts argument.
type subOptions struct {
	id                uint32 // subscription identifier, when hasID
	hasID             bool
	qos               byte
	noLocal           bool
	retainAsPublished bool
	retainHandling    byte
	v311              bool
}

// bindingArgs are the arguments of the subscription's binding: none for
// MQTT 3.1.1, as in RabbitMQ.
func (o subOptions) bindingArgs(key string) model.Table {
	if o.v311 {
		return nil
	}
	opts := model.Table{
		"no-local": o.noLocal, "qos": int32(o.qos),
		"retain-as-published": o.retainAsPublished, "retain-handling": int32(o.retainHandling),
	}
	if o.hasID {
		opts["id"] = int32(o.id)
	}
	return model.Table{"x-binding-key": key, "x-mqtt-subscription-opts": opts}
}

// parseSubOptions reads the options back from binding arguments.
func parseSubOptions(args model.Table) subOptions {
	// After a restart the arguments come back from JSON as a plain map
	// with float64 numbers.
	var t map[string]any
	switch x := args["x-mqtt-subscription-opts"].(type) {
	case model.Table:
		t = x
	case map[string]any:
		t = x
	default:
		return subOptions{v311: true}
	}
	num := func(v any) uint32 {
		switch x := v.(type) {
		case int32:
			return uint32(x)
		case int64:
			return uint32(x)
		case int:
			return uint32(x)
		case uint8:
			return uint32(x)
		case float64:
			return uint32(x)
		}
		return 0
	}
	b := func(v any) bool { x, _ := v.(bool); return x }
	_, hasID := t["id"]
	return subOptions{
		id: num(t["id"]), hasID: hasID, qos: byte(num(t["qos"])), noLocal: b(t["no-local"]),
		retainAsPublished: b(t["retain-as-published"]), retainHandling: byte(num(t["retain-handling"])),
	}
}

// The limits RabbitMQ announces in CONNACK: topic aliases a client may use
// and mqtt.max_packet_size_authenticated.
const (
	topicAliasMaximum = 16
	maxPacketSize     = 16 << 20
)

// maxSessionExpiry is the session expiry cap: RabbitMQ's
// mqtt.max_session_expiry_interval_seconds, a day by default, which also
// applies to MQTT 3.1.1 persistent sessions.
func (s *Server) maxSessionExpiry() uint32 {
	if s.MaxSessionExpiry == 0 {
		return 86400
	}
	return s.MaxSessionExpiry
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
	// pid names the connection in events; connectedAt is when it opened.
	pid         string
	connectedAt time.Time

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
	// RabbitMQ accepts MQTT 3.1 (MQIsdp), 3.1.1 and 5 and closes the
	// connection without a CONNACK on any other name and level.
	if r.err != nil || !protocolApproved(proto, level) {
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
	if c.clientID == "" && !c.clean && level < 5 {
		c.sendConnack(0, 2) // identifier rejected
		return false
	}
	if c.clientID == "" {
		c.clientID = randomID()
		c.assignedID = true
		c.clean = true
	}
	// MQTT 3.1.1 sessions persist until clean session; MQTT 5 ones for the
	// session expiry interval. RabbitMQ caps both at a day.
	if level == 5 {
		c.persistent = c.sessionExpiry > 0
		c.expiry = min(c.sessionExpiry, c.srv.maxSessionExpiry())
	} else {
		c.persistent = !c.clean
		if c.persistent {
			c.expiry = c.srv.maxSessionExpiry()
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
	vhost := c.srv.VHost
	if vhost == "" {
		vhost = "/"
	}
	// As RabbitMQ, "vhost:user" selects the vhost, split at the last colon
	// unless mqtt.ignore_colons_in_username is set.
	if i := strings.LastIndexByte(username, ':'); i >= 0 && !c.srv.IgnoreColonsInUsername {
		vhost, username = username[:i], username[i+1:]
	}
	// As RabbitMQ, a missing vhost is refused before the login, as bad
	// credentials.
	v, ok := c.srv.Broker.VHost(vhost)
	if !ok {
		return c.refuseConnect(4, 0x86)
	}
	name, authOK := c.srv.Broker.Auth().Login(auth.LoginRequest{Username: username, Password: password, Remote: c.nc.RemoteAddr(),
		Extra: [][2]string{{"vhost", vhost}, {"client_id", c.clientID}, {"password", ""}}})
	c.pid = c.srv.Broker.NewPid()
	c.emitAuthentication(authOK, username)
	if !authOK {
		return c.refuseConnect(4, 0x86)
	}
	username = name
	if !c.srv.Broker.Auth().HasVHostFrom(username, vhost, c.nc.RemoteAddr(), [][2]string{{"client_id", c.clientID}}) {
		return c.refuseConnect(5, 0x87)
	}
	c.v = v
	c.user = username
	// Like RabbitMQ, the vhost and user connection limits are checked
	// before the session is touched, and refused with "quota exceeded".
	id, lerr := c.srv.Broker.AdmitConnection(broker.ConnectionInfo{
		Stats:    broker.StatsOf(c.nc),
		Protocol: "MQTT " + versionString(level), Remote: c.nc.RemoteAddr().String(),
		ClientProperties: model.Table{"client_id": c.clientID},
		User:             username, VHost: vhost, State: "running", Blocked: c.throttle.Blocked,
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
	c.connectedAt = time.Now()
	c.emitConnection("connection.created")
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

func protocolApproved(name string, level byte) bool {
	switch level {
	case 3:
		return name == "MQIsdp"
	case 4, 5:
		return name == "MQTT"
	}
	return false
}

// versionString is the version in the management API's protocol label.
func versionString(level byte) string {
	switch level {
	case 5:
		return "5-0"
	case 3:
		return "3-1"
	}
	return "3-1-1"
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
		// The properties RabbitMQ sends (its order varies between boots: an
		// Erlang map); refusals carry none.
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
	if !c.allowed("exchange", "amq.topic", "write") || !c.topicAllowed(topic, "write") {
		// RabbitMQ's default (mqtt.disconnect_on_unauthorized) closes the
		// connection on a refused publish, whatever its QoS.
		c.cleanup(false)
		return
	}
	msg := newMessage(topic, body, qos, props, time.Now())
	msg.MQTT.ClientID, msg.MQTT.Retain = c.clientID, retain
	if retain && c.v != nil {
		c.retain(topic, msg, qos)
	}
	routed := 0
	if c.v != nil {
		routed = c.publish(amqpTopic(topic), msg)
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

// publish routes a message through amq.topic, traced by the firehose
// tracer, and returns the number of queues it was routed to.
func (c *conn) publish(key string, msg *model.Message) int {
	res, _ := c.v.PublishMessage("amq.topic", key, msg)
	if c.v.Tracing() {
		c.v.TracePublish(c.traceSource(), "amq.topic", key, msg, res.Queues)
	}
	return res.Routed
}

// traceSource identifies the connection in trace messages: MQTT has no
// channels, so RabbitMQ reports channel 0.
func (c *conn) traceSource() broker.TraceSource {
	return broker.TraceSource{Connection: c.nc.RemoteAddr().String() + " -> " + c.nc.LocalAddr().String(), User: c.user}
}

// SilentCloseDelay is how long a refused login waits before its CONNACK,
// as RabbitMQ's MQTT plugin does to slow down credential guessing.
var SilentCloseDelay = 3 * time.Second

// refuseConnect answers a refused login after SilentCloseDelay with the
// MQTT 3 or MQTT 5 return code.
func (c *conn) refuseConnect(v3, v5 byte) bool {
	time.Sleep(SilentCloseDelay)
	if c.level >= 5 {
		c.sendConnack(0, v5)
	} else {
		c.sendConnack(0, v3)
	}
	return false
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
	props := parseProperties(r, c.level)
	id, hasID := props[propSubscriptionID].(uint32)
	type sub struct {
		filter string
		opts   subOptions
		isNew  bool
	}
	var subs []sub
	for r.remain() > 0 {
		filter := r.utf8()
		o := r.u8()
		opts := subOptions{qos: o & 3, v311: c.level < 5}
		if c.level >= 5 {
			opts.id, opts.hasID = id, hasID
			opts.noLocal = o&0x04 != 0
			opts.retainAsPublished = o&0x08 != 0
			opts.retainHandling = (o >> 4) & 3
		}
		if opts.retainHandling == 3 {
			r.err = errors.New("mqtt: invalid retain handling")
		}
		subs = append(subs, sub{filter: filter, opts: opts})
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
	for i, s := range subs {
		if failed != 0 {
			codes = append(codes, failed)
			continue
		}
		// As in RabbitMQ, a subscription is new unless a binding with the
		// same options exists.
		c.stateMu.Lock()
		prev, existed := c.subs[s.filter]
		c.stateMu.Unlock()
		want := s.opts
		want.qos = min(want.qos, 1)
		subs[i].isNew = !existed || prev.opts != want
		if code := c.subscribe(s.filter, s.opts); code < 0x80 {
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
		// Retain handling: 0 always sends retained messages, 1 only for a
		// new subscription, 2 never.
		if s.opts.retainHandling == 0 || s.opts.retainHandling == 1 && s.isNew {
			c.sendRetained(s.filter, s.opts.qos)
		}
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
func (c *conn) allowed(kind, name, action string) bool {
	return c.v == nil || c.srv.Broker.Auth().Can(c.user, c.v.Name, kind, name, action)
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
func (c *conn) subscribe(filter string, opts subOptions) byte {
	opts.qos = min(opts.qos, 1) // RabbitMQ grants QoS 1 at most
	qos := opts.qos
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
		if !c.allowed("queue", name, "configure") {
			return c.subscribeFailure(0x87)
		}
		var err *broker.Error
		if shared {
			q, err = c.v.As(c.user).DeclareQueue(name, false, false, false, false, nil, "")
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
			q, err = c.v.As(c.user).DeclarePluginQueue(name, true, !c.persistent, args, c.owner(), kind)
			if q != nil && kind != "" {
				q.SetSoftLimit(c.srv.MailboxSoftLimit)
			}
		}
		if q == nil {
			return c.declareFailure(err)
		}
	}
	// Binding needs write on the queue and read on the exchange; consuming
	// read on the queue.
	if !c.allowed("queue", name, "write") || !c.allowed("exchange", "amq.topic", "read") || !c.allowed("queue", name, "read") {
		return c.subscribeFailure(0x87)
	}
	c.stateMu.Lock()
	prev, had := c.subs[filter]
	c.stateMu.Unlock()
	key := amqpTopic(topicFilter)
	args := opts.bindingArgs(key)
	if had && (prev.queue != q || prev.opts != opts) {
		// A new QoS moves the subscription to the other queue; new options
		// replace its binding.
		_ = c.v.UnbindQueue(prev.queue.Name, "amq.topic", amqpTopic(prev.topic), prev.opts.bindingArgs(amqpTopic(prev.topic)))
	}
	if err := c.v.As(c.user).BindQueue(q.Name, "amq.topic", key, args); err != nil {
		return c.subscribeFailure(0x80)
	}
	tag, err := c.consume(q, qos)
	if err != nil {
		return c.subscribeFailure(0x80)
	}
	sub := subscription{queue: q, tag: tag, topic: topicFilter, regID: prev.regID, opts: opts}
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
	c.emitConsumer(true, c.user, consumer)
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
			c.subs[filter] = subscription{queue: q, tag: tag, topic: filter, regID: id, opts: parseSubOptions(b.Args)}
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
		key := amqpTopic(sub.topic)
		_ = c.v.UnbindQueue(sub.queue.Name, "amq.topic", key, sub.opts.bindingArgs(key))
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
		c.emitConsumer(false, c.user, consumer)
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
	ids, retainFlag, skip := c.matchSubscriptions(consumer.Queue, e.Message)
	if skip {
		// Only no-local subscriptions matched the client's own message.
		consumer.Queue.Ack(consumer, e.ID)
		return nil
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
	props := deliveryProperties(e.Message, time.Now())
	if len(ids) > 0 {
		pw := &writer{b: append([]byte(nil), props...)}
		for _, id := range ids {
			pw.u8(propSubscriptionID)
			pw.varint(id)
		}
		props = pw.b
	}
	writeProperties(w, c.level, props)
	w.raw(e.Message.Body)
	header := byte(PUBLISH<<4) | (qos << 1)
	if retainFlag {
		header |= 1
	}
	if qos > 0 && e.Redelivered {
		header |= 0x08 // DUP: delivered before, to this session's last connection
	}
	if err := c.writePacket(header, w.b); err != nil {
		return err
	}
	if c.v != nil && c.v.Tracing() {
		c.v.TraceDeliver(c.traceSource(), consumer.Queue.Name, e.Message, e.Redelivered)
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

// matchSubscriptions returns the identifiers of the subscriptions on q that
// match a message (ascending), whether a retain-as-published one keeps its
// retain flag, and whether it must be skipped because only no-local
// subscriptions matched the client's own message.
func (c *conn) matchSubscriptions(q *broker.Queue, m *model.Message) ([]uint32, bool, bool) {
	own := m.MQTT != nil && m.MQTT.ClientID == c.clientID
	var ids []uint32
	retain, matched, local := false, false, false
	c.stateMu.Lock()
	for _, sub := range c.subs {
		if sub.queue != q || !broker.TopicMatches(amqpTopic(sub.topic), m.RoutingKey) {
			continue
		}
		if sub.opts.noLocal && own {
			local = true
			continue
		}
		matched = true
		if sub.opts.hasID && !slices.Contains(ids, sub.opts.id) {
			ids = append(ids, sub.opts.id)
		}
		if sub.opts.retainAsPublished && m.MQTT != nil && m.MQTT.Retain {
			retain = true
		}
	}
	c.stateMu.Unlock()
	slices.Sort(ids)
	return ids, retain, local && !matched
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
	// Requeue newest first: each goes back to the head of its queue, so a
	// resumed session gets them in delivery order.
	pending := slices.Collect(maps.Values(outbound))
	slices.SortFunc(pending, func(a, b *outMsg) int { return cmp.Compare(b.entry.ID, a.entry.ID) })
	for _, m := range pending {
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
	if c.connID != 0 {
		c.emitConnection("connection.closed")
	}
	for _, consumer := range consumers {
		consumer.Queue.RemoveConsumer(consumer)
		// The queue drops the consumers of a closed connection.
		c.emitConsumer(false, broker.InternalActor, consumer)
	}
	if !c.persistent && c.v != nil {
		c.deleteSession()
	}
	c.unregisterClient()
	if !graceful && c.will != nil && c.v != nil {
		if c.willRetain {
			c.retain(c.willTopic, c.will, c.willQoS)
		}
		c.publish(amqpTopic(c.willTopic), c.will)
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
