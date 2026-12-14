package broker

import (
	"crypto/tls"
	"fmt"
	"hash/fnv"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// The event exchange of the rabbitmq_event_exchange plugin: when the plugin
// is enabled, the default vhost has this exchange and the broker publishes
// an event to it for each change of state (connections, channels, consumers,
// queues, exchanges, bindings, users, permissions, policies, vhosts...), as
// RabbitMQ 4.3 does. The routing key is the event's name and the headers its
// properties; the body is empty.
const (
	EventExchange = "amq.rabbitmq.event"
	// InternalActor is the user_who_performed_action of what the broker does
	// on its own, as in RabbitMQ.
	InternalActor = "rmq-internal"
)

// eventQueue publishes events in order from one goroutine, so that emitting
// never waits for, or takes, the locks of the code that changed the state.
type eventQueue struct {
	mu      sync.Mutex
	pending []event
	wake    chan struct{}
	stop    chan struct{}
}

type event struct {
	name    string
	headers model.Table
	at      time.Time
}

func newEventQueue() *eventQueue {
	return &eventQueue{wake: make(chan struct{}, 1), stop: make(chan struct{})}
}

func (q *eventQueue) push(e event) {
	q.mu.Lock()
	q.pending = append(q.pending, e)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *eventQueue) run(b *Broker) {
	for {
		select {
		case <-q.stop:
			return
		case <-q.wake:
		}
		q.mu.Lock()
		batch := q.pending
		q.pending = nil
		q.mu.Unlock()
		for _, e := range batch {
			b.publishEvent(e)
		}
	}
}

// EventsEnabled reports whether events are published.
func (b *Broker) EventsEnabled() bool { return b.events != nil && b.eventsReady.Load() }

// Emit publishes an event to the event exchange. actor, when not empty, is
// the user_who_performed_action header. It is safe to call with any lock
// held: the event is published later, in order, by another goroutine.
func (b *Broker) Emit(name, actor string, headers model.Table) {
	if !b.EventsEnabled() || isQuiet(actor) {
		return
	}
	if actor != "" {
		headers["user_who_performed_action"] = actor
	}
	b.events.push(event{name: name, headers: headers, at: time.Now()})
}

func (b *Broker) publishEvent(e event) {
	v, ok := b.VHost(b.cfg.DefaultVHost)
	if !ok {
		return
	}
	ex, ok := v.Exchange(EventExchange)
	if !ok {
		return
	}
	e.headers["timestamp_in_ms"] = e.at.UnixMilli()
	msg := &model.Message{Exchange: EventExchange, RoutingKey: e.name, Body: []byte{},
		Properties: model.Properties{Headers: e.headers, DeliveryMode: 2, Timestamp: e.at.Unix()}}
	for _, q := range v.route(ex, e.name, msg) {
		_, _ = q.offer(model.Entry{ID: b.NextID(), Message: msg}, nil)
	}
}

// ---- object events ----------------------------------------------------------

func (v *VHost) emitExchangeCreated(actor string, e *Exchange) {
	v.broker.notifyChange(Change{Kind: ExchangeChanged, VHost: v.Name, Name: e.Name})
	if !v.broker.EventsEnabled() {
		return
	}
	policy := e.Policy()
	v.broker.Emit("exchange.created", actor, model.Table{
		"name": e.Name, "vhost": v.Name, "type": e.Type, "durable": e.Durable,
		"auto_delete": e.AutoDelete, "internal": e.Internal,
		"arguments": ErlangTable(e.Args), "policy": policy,
	})
}

func (v *VHost) emitExchangeDeleted(actor, name string) {
	v.broker.notifyChange(Change{Kind: ExchangeDeleted, VHost: v.Name, Name: name})
	if !v.broker.EventsEnabled() {
		return
	}
	v.broker.Emit("exchange.deleted", actor, model.Table{"name": name, "vhost": v.Name})
}

func (v *VHost) emitQueueCreated(actor string, q *Queue) {
	v.broker.notifyChange(Change{Kind: QueueChanged, VHost: v.Name, Name: q.Name})
	if !v.broker.EventsEnabled() {
		return
	}
	h := model.Table{
		"name": q.Name, "vhost": v.Name, "durable": q.Durable, "auto_delete": q.AutoDelete,
		"arguments": ErlangTable(q.Args), "type": queueTypeModule(q),
	}
	// Each queue type reports its own fields, as RabbitMQ's do.
	switch q.Opts.QueueType {
	case "stream":
	case "quorum":
		h["exclusive"] = false
	default:
		node := v.broker.cfg.NodeName
		owner := ""
		if q.Exclusive {
			// The owning connection's process, as RabbitMQ reports it.
			f := fnv.New32a()
			f.Write([]byte(q.Owner))
			owner = v.broker.Pid(uint64(f.Sum32()) << 20)
		}
		h["exclusive"], h["owner_pid"], h["leader"], h["members"] = q.Exclusive, owner, node, []any{node}
	}
	v.broker.Emit("queue.created", actor, h)
}

func (v *VHost) emitQueueDeleted(actor string, q *Queue) {
	v.broker.notifyChange(Change{Kind: QueueDeleted, VHost: v.Name, Name: q.Name})
	if !v.broker.EventsEnabled() {
		return
	}
	v.broker.Emit("queue.deleted", actor, model.Table{"name": q.Name, "vhost": v.Name, "type": queueTypeModule(q)})
}

func (v *VHost) emitBinding(event, actor string, source *Exchange, b *Binding) {
	v.broker.notifyChange(Change{Kind: BindingsChanged, VHost: v.Name, Name: source.Name})
	if !v.broker.EventsEnabled() {
		return
	}
	kind, name := destination(b)
	v.broker.Emit(event, actor, model.Table{
		"source_name": source.Name, "source_kind": "exchange",
		"destination_name": name, "destination_kind": kind,
		"routing_key": b.RoutingKey, "arguments": ErlangTable(b.Args), "vhost": v.Name,
	})
}

// queueTypeModule names a queue's type the way RabbitMQ's events do.
func queueTypeModule(q *Queue) string {
	switch q.Opts.QueueType {
	case "quorum":
		return "rabbit_quorum_queue"
	case "stream":
		return "rabbit_stream_queue"
	}
	return "rabbit_classic_queue"
}

// ---- Erlang formatting ------------------------------------------------------

// ErlangTable formats an AMQP table as RabbitMQ's events show arguments and
// client properties: one {<<"key">>,type,value} string per field, sorted by
// key.
func ErlangTable(t model.Table) []any {
	keys := make([]string, 0, len(t))
	for k := range t {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]any, len(keys))
	for i, k := range keys {
		out[i] = erlangField(k, t[k])
	}
	return out
}

// ErlangFields is ErlangTable keeping the fields in the order given.
func ErlangFields(keys []string, t model.Table) []any {
	out := make([]any, 0, len(keys))
	for _, k := range keys {
		if v, ok := t[k]; ok {
			out = append(out, erlangField(k, v))
		}
	}
	return out
}

// AMQPFieldType is the AMQP 0-9-1 type name of a table value, as Erlang
// shows it: longstr, signedint, table...
func AMQPFieldType(v any) string { return fieldType(v) }

// ErlangValue formats a table value as Erlang prints it.
func ErlangValue(v any) string { return erlangValue(v) }

func erlangField(k string, v any) string {
	return "{" + erlangBinary(k) + "," + fieldType(v) + "," + erlangValue(v) + "}"
}

func erlangValue(v any) string {
	switch x := v.(type) {
	case string:
		return erlangBinary(x)
	case []byte:
		return erlangBinary(string(x))
	case bool:
		return strconv.FormatBool(x)
	case nil:
		return "undefined"
	case float32:
		return erlangFloat(float64(x))
	case float64:
		return erlangFloat(x)
	case time.Time:
		return strconv.FormatInt(x.Unix(), 10)
	case model.Table:
		return "[" + strings.Join(stringsOf(ErlangTable(x)), ",") + "]"
	case map[string]any:
		return erlangValue(model.Table(x))
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = "{" + fieldType(e) + "," + erlangValue(e) + "}"
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	if i, ok := intValue(v); ok {
		return strconv.FormatInt(i, 10)
	}
	return fmt.Sprint(v)
}

func erlangFloat(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return strconv.FormatFloat(f, 'f', 1, 64)
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func stringsOf(list []any) []string {
	out := make([]string, len(list))
	for i, s := range list {
		out[i], _ = s.(string)
	}
	return out
}

// ErlangIP formats an address as the Erlang tuple RabbitMQ's events show.
// RabbitMQ listens on IPv6, so IPv4 peers appear IPv4-mapped.
func ErlangIP(addr net.Addr) (host string, port int) {
	ip, p := splitAddr(addr)
	if ip == nil {
		return "", p
	}
	ip16 := ip.To16()
	parts := make([]string, 8)
	for i := range 8 {
		parts[i] = strconv.Itoa(int(ip16[2*i])<<8 | int(ip16[2*i+1]))
	}
	return "{" + strings.Join(parts, ",") + "}", p
}

func splitAddr(addr net.Addr) (net.IP, int) {
	switch a := addr.(type) {
	case *net.TCPAddr:
		return a.IP, a.Port
	case nil:
		return nil, 0
	}
	h, p, err := net.SplitHostPort(addr.String())
	if err != nil {
		return nil, 0
	}
	port, _ := strconv.Atoi(p)
	return net.ParseIP(h), port
}

// ErlangCharList is a string as the list of character codes RabbitMQ's
// events show for Erlang strings.
func ErlangCharList(s string) []any {
	out := make([]any, 0, len(s))
	for _, r := range s {
		out = append(out, int32(r))
	}
	return out
}

// Pid makes an Erlang-like process identifier for events, unique per kind
// and number, so the events about one connection or channel share it.
func (b *Broker) Pid(n uint64) string {
	return fmt.Sprintf("<%s.%d.%d.0>", b.cfg.NodeName, b.stats.Started.Unix(), n)
}

var pidSeq atomic.Uint64

// NewPid returns a new process identifier for the events of a connection,
// channel or session.
func (b *Broker) NewPid() string { return b.Pid(pidSeq.Add(1)) }

// NetworkHeaders are the address headers of connection and authentication
// events: host, port, peer_host, peer_port and ssl.
func NetworkHeaders(nc net.Conn, h model.Table) model.Table {
	host, port := ErlangIP(nc.LocalAddr())
	peerHost, peerPort := ErlangIP(nc.RemoteAddr())
	h["host"], h["port"], h["peer_host"], h["peer_port"] = host, int32(port), peerHost, int32(peerPort)
	_, isTLS := nc.(*tls.Conn)
	h["ssl"] = isTLS
	return h
}

// TLSHeaders are the certificate and cipher headers of a connection event,
// empty as RabbitMQ shows them for a plain connection.
func TLSHeaders(h model.Table) model.Table {
	for _, k := range []string{"peer_cert_issuer", "peer_cert_subject", "peer_cert_serial_number", "peer_cert_validity",
		"ssl_protocol", "ssl_key_exchange", "ssl_cipher", "ssl_hash"} {
		h[k] = ""
	}
	return h
}

// ConsumerEvent describes a consumer in consumer events.
type ConsumerEvent struct {
	Tag, Queue, VHost      string
	Channel                string // the pid of its channel, session or connection
	Exclusive, AckRequired bool
	Prefetch               int
	Args                   model.Table
}

// EmitConsumerCreated and EmitConsumerDeleted publish consumer events.
func (b *Broker) EmitConsumerCreated(actor string, c ConsumerEvent) {
	if !b.EventsEnabled() {
		return
	}
	b.Emit("consumer.created", actor, model.Table{
		"consumer_tag": c.Tag, "queue": c.Queue, "vhost": c.VHost, "channel": c.Channel,
		"exclusive": c.Exclusive, "ack_required": c.AckRequired, "prefetch_count": int32(c.Prefetch),
		"arguments": ErlangTable(c.Args),
	})
}

func (b *Broker) EmitConsumerDeleted(actor string, c ConsumerEvent) {
	if !b.EventsEnabled() {
		return
	}
	b.Emit("consumer.deleted", actor, model.Table{
		"consumer_tag": c.Tag, "queue": c.Queue, "vhost": c.VHost, "channel": c.Channel,
	})
}

// ---- sessions ---------------------------------------------------------------

// Session performs operations on a vhost on behalf of a user, who is named
// as user_who_performed_action in the events. The VHost methods themselves
// act as the broker (rmq-internal).
type Session struct {
	v    *VHost
	user string
}

// As returns a session acting as user.
func (v *VHost) As(user string) Session { return Session{v: v, user: user} }

func (s Session) DeclareExchange(name, typ string, passive, durable, autoDelete, internal bool, args model.Table) (*Exchange, *Error) {
	return s.v.declareExchange(s.user, name, typ, passive, durable, autoDelete, internal, args)
}

func (s Session) DeleteExchange(name string, ifUnused bool) *Error {
	return s.v.deleteExchange(s.user, name, ifUnused)
}

func (s Session) DeclareQueue(name string, passive, durable, exclusive, autoDelete bool, args model.Table, owner string) (*Queue, *Error) {
	return s.v.declareQueue(s.user, name, passive, durable, exclusive, autoDelete, args, owner, true, "")
}

func (s Session) DeclarePluginQueue(name string, durable, exclusive bool, args model.Table, owner, kind string) (*Queue, *Error) {
	return s.v.declareQueue(s.user, name, false, durable, exclusive, false, args, owner, false, kind)
}

func (s Session) DeleteQueue(name string, ifUnused, ifEmpty bool) *Error {
	return s.v.deleteQueue(s.user, name, ifUnused, ifEmpty)
}

func (s Session) BindQueue(queueName, exchangeName, routingKey string, args model.Table) *Error {
	return s.v.bindQueue(s.user, queueName, exchangeName, routingKey, args)
}

func (s Session) UnbindQueue(queueName, exchangeName, routingKey string, args model.Table) *Error {
	return s.v.unbindQueue(s.user, queueName, exchangeName, routingKey, args)
}

func (s Session) BindExchange(destination, source, routingKey string, args model.Table) *Error {
	return s.v.bindExchange(s.user, destination, source, routingKey, args)
}

func (s Session) UnbindExchange(destination, source, routingKey string, args model.Table) *Error {
	return s.v.unbindExchange(s.user, destination, source, routingKey, args)
}
