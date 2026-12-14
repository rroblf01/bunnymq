package broker

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// Config is the subset of broker configuration needed by the core.
type Config struct {
	DefaultVHost string
	SyncWrites   bool
	NodeName     string
	// ConsumerTimeout is consumer_timeout: how long a delivery to a quorum
	// queue consumer may stay unacknowledged. 0 disables it.
	ConsumerTimeout time.Duration
	// ConsumerTimeoutClose closes the channel on timeout
	// (consumer_timeout_response = close_channel) instead of cancelling the
	// consumer and returning its messages.
	ConsumerTimeoutClose bool
	// ConsistentHashExchange enables the x-consistent-hash exchange type
	// (rabbitmq_consistent_hash_exchange).
	ConsistentHashExchange bool
	// EventExchange enables the rabbitmq_event_exchange plugin's exchange.
	EventExchange bool
	// Federation enables the x-federation-upstream exchange type of the
	// rabbitmq_federation plugin.
	Federation bool
}

// Stats holds broker-wide counters.
type Stats struct {
	Started   time.Time
	Published atomic.Uint64
	Delivered atomic.Uint64
	Acked     atomic.Uint64

	// The counters below back RabbitMQ's Prometheus metrics.
	Routed            atomic.Uint64 // client publishes routed to a queue
	Unroutable        atomic.Uint64 // client publishes routed nowhere
	Returned          atomic.Uint64 // unroutable mandatory publishes returned
	Confirmed         atomic.Uint64 // publisher confirms sent
	Redelivered       atomic.Uint64 // deliveries with the redelivered flag
	Gets              atomic.Uint64 // successful basic.get
	GetEmpty          atomic.Uint64 // basic.get on an empty queue
	ConnectionsOpened atomic.Uint64
	ConnectionsClosed atomic.Uint64
	ChannelsOpened    atomic.Uint64
	ChannelsClosed    atomic.Uint64
	QueuesDeclared    atomic.Uint64
	QueuesCreated     atomic.Uint64
	QueuesDeleted     atomic.Uint64

	DeadLetteredExpired       atomic.Uint64
	DeadLetteredMaxlen        atomic.Uint64
	DeadLetteredRejected      atomic.Uint64
	DeadLetteredDeliveryLimit atomic.Uint64
}

// ConnectionInfo is a management-facing view of a client connection.
type ConnectionInfo struct {
	ID       uint64         `json:"id"`
	Protocol string         `json:"protocol"`
	Remote   string         `json:"remote"`
	User     string         `json:"user"`
	VHost    string         `json:"vhost"`
	Channels int            `json:"channels"`
	State    string         `json:"state"`
	Since    time.Time      `json:"since"`
	Details  map[string]any `json:"details,omitempty"`
	// Direct marks a connection the broker opened to itself (a shovel's or
	// a federation link's "amqp://" end), named by its PID as in RabbitMQ.
	Direct bool   `json:"direct,omitempty"`
	PID    string `json:"pid,omitempty"`

	// Local is the server side of the socket, used for RabbitMQ-style
	// connection names ("client:port -> server:port").
	Local string `json:"local,omitempty"`
	// ClientProperties are the properties the client sent at connect time.
	ClientProperties model.Table `json:"client_properties,omitempty"`
	// Heartbeat and FrameMax are the negotiated tuning values (0 if n/a).
	Heartbeat  int  `json:"timeout,omitempty"`
	FrameMax   int  `json:"frame_max,omitempty"`
	ChannelMax int  `json:"channel_max,omitempty"`
	TLS        bool `json:"ssl,omitempty"`

	// Close, when set, force-closes the connection with a reason.
	Close func(reason string) `json:"-"`
	// ChannelInfo, when set, reports the connection's open channels.
	ChannelInfo func() []ChannelInfo `json:"-"`
	// Blocked, when set, reports whether a resource alarm stopped reading
	// from the connection.
	Blocked func() bool `json:"-"`
	// Stats, when set, reports the socket's traffic counters.
	Stats func() IOStats `json:"-"`
	// StreamClients, when set, reports a stream protocol connection's
	// publishers and consumers.
	StreamClients func() ([]StreamPublisherInfo, []StreamConsumerInfo) `json:"-"`
}

// StreamPublisherInfo describes a publisher of a stream protocol connection.
type StreamPublisherInfo struct {
	ID                            uint8
	Reference, Stream             string
	Published, Confirmed, Errored uint64
}

// StreamConsumerInfo describes a subscription of a stream protocol
// connection. Offset is the last offset delivered (valid when Consumed > 0).
type StreamConsumerInfo struct {
	ID                   uint8
	Stream               string
	Offset, OffsetLag    uint64
	Consumed             uint64
	Credits              int
	Active, SingleActive bool
	Properties           map[string]string
}

// IOStats are a connection's socket counters: octets and read or write calls.
type IOStats struct {
	RecvOct, SendOct, RecvCnt, SendCnt uint64
}

// IOCounter is implemented by sockets that count their traffic.
type IOCounter interface {
	IOStats() IOStats
}

// StatsOf returns the traffic counters of a socket, looking through TLS, or
// nil when the socket does not count (such as a WebSocket connection).
func StatsOf(nc net.Conn) func() IOStats {
	if t, ok := nc.(*tls.Conn); ok {
		nc = t.NetConn()
	}
	if c, ok := nc.(IOCounter); ok {
		return c.IOStats
	}
	return nil
}

// Name returns the RabbitMQ-style connection name.
func (c ConnectionInfo) Name() string {
	if c.Direct {
		return c.PID
	}
	if c.Local == "" {
		return c.Remote
	}
	return c.Remote + " -> " + c.Local
}

// ChannelInfo is a management view of one protocol channel.
type ChannelInfo struct {
	Number              int
	Prefetch            int
	GlobalPrefetch      int
	Unacked             int
	Consumers           int
	Confirm             bool
	Transactional       bool
	UncommittedMessages int
	UncommittedAcks     int
	State               string
}

// SubscriptionInfo is a management-facing view of a protocol subscription or
// link. AMQP 0-9-1 consumers are represented by queue consumers directly.
type SubscriptionInfo struct {
	ID           string    `json:"id"`
	Protocol     string    `json:"protocol"`
	ConnectionID uint64    `json:"connection_id"`
	User         string    `json:"user"`
	VHost        string    `json:"vhost"`
	Queue        string    `json:"queue"`
	Destination  string    `json:"destination"`
	ConsumerTag  string    `json:"consumer_tag"`
	State        string    `json:"state"`
	Since        time.Time `json:"since"`
}

// Broker is the protocol-neutral core.
type Broker struct {
	cfg      Config
	params   paramRegistry
	watchers watchList
	auth     *auth.Store
	// store is exported through Save so protocol adapters can persist metadata.
	store *store.Store

	// saveMu serialises metadata snapshots so an older snapshot can never be
	// written after a newer one.
	saveMu sync.Mutex
	// saved is set once Close has written the final snapshot.
	saved bool

	mu       sync.RWMutex
	vhosts   map[string]*VHost
	closed   bool
	nextID   atomic.Uint64
	conns    map[uint64]*ConnectionInfo
	nextConn atomic.Uint64
	subs     map[string]SubscriptionInfo
	nextSub  atomic.Uint64
	// tracedGone names deleted vhosts that were traced: RabbitMQ keeps
	// tracing on for a name, so a vhost recreated under it is traced.
	tracedGone map[string]bool

	stats Stats

	// events publishes to the event exchange; nil without the plugin.
	// eventsReady is set once the state on disk is restored, which emits no
	// events.
	events      *eventQueue
	eventsReady atomic.Bool

	alarms    *Alarms
	alarmStop chan struct{}

	clusterName string

	// repl replicates the metadata commands of a cluster member, and
	// remote serves and uses the queues of the other nodes.
	repl   Replicator
	remote *remote
	// singletonWatchers are told when the node running the singletons
	// may have changed.
	singletonWatchers []func()
}

// ClusterName returns the cluster name reported by the management API.
func (b *Broker) ClusterName() string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.clusterName == "" {
		return b.cfg.NodeName
	}
	return b.clusterName
}

// SetClusterName changes and persists the cluster name.
func (b *Broker) SetClusterName(name string) error {
	return b.exec(&command{Op: opClusterName, Name: name})
}

func applyClusterName(b *Broker, c *command) error {
	b.mu.Lock()
	b.clusterName = c.Name
	b.mu.Unlock()
	return b.save()
}

// NodeName returns the node name.
func (b *Broker) NodeName() string { return b.cfg.NodeName }

// New creates a broker and restores metadata from dataDir.
func New(cfg Config, st *store.Store, au *auth.Store) (*Broker, error) {
	if cfg.DefaultVHost == "" {
		cfg.DefaultVHost = "/"
	}
	b := &Broker{
		cfg:    cfg,
		auth:   au,
		store:  st,
		vhosts: make(map[string]*VHost),
		conns:  make(map[uint64]*ConnectionInfo),
		subs:   make(map[string]SubscriptionInfo),

		alarms:    newAlarms(),
		alarmStop: make(chan struct{}),
	}
	b.stats.Started = time.Now()
	b.nextID.Store(1)

	var snap Snapshot
	err := st.LoadJSON("meta.json", &snap)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err == nil {
		if err := b.restore(snap); err != nil {
			return nil, err
		}
	}
	if len(b.vhosts) == 0 {
		v := newVHost(b, cfg.DefaultVHost)
		b.vhosts[cfg.DefaultVHost] = v
		if err := b.save(); err != nil {
			return nil, err
		}
	}
	if _, ok := b.vhosts[cfg.DefaultVHost]; !ok {
		b.vhosts[cfg.DefaultVHost] = newVHost(b, cfg.DefaultVHost)
	}
	for _, v := range b.vhosts {
		v.ensureBuiltins()
	}
	if cfg.EventExchange {
		b.events = newEventQueue()
		go b.events.run(b)
		b.eventsReady.Store(true)
	}
	return b, nil
}

// Auth returns the user store.
func (b *Broker) Auth() *auth.Store { return b.auth }

// SyncWrites reports whether durable queue writes are fsynced.
func (b *Broker) SyncWrites() bool { return b.cfg.SyncWrites }

// Store returns the underlying store.
func (b *Broker) Store() *store.Store { return b.store }

// Stats returns broker counters.
func (b *Broker) Stats() *Stats { return &b.stats }

// NextID allocates a process-unique message identifier.
func (b *Broker) NextID() uint64 { return b.nextID.Add(1) }

// VHost looks up a virtual host.
func (b *Broker) VHost(name string) (*VHost, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	v, ok := b.vhosts[name]
	return v, ok
}

// VHosts returns all virtual hosts.
func (b *Broker) VHosts() []*VHost {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]*VHost, 0, len(b.vhosts))
	for _, v := range b.vhosts {
		out = append(out, v)
	}
	return out
}

// DeclareVHost creates a virtual host.
func (b *Broker) DeclareVHost(name string) error { return b.DeclareVHostAs(InternalActor, name) }

// DeclareVHostAs creates a virtual host on behalf of a user, who is named in
// the events.
func (b *Broker) DeclareVHostAs(actor, name string) error {
	if name == "" {
		return errors.New("broker: empty vhost name")
	}
	if _, ok := b.VHost(name); ok {
		return nil
	}
	return b.exec(&command{Op: opVHostDeclare, Actor: actor, VHost: name})
}

func applyVHostDeclare(b *Broker, c *command) error {
	actor, name := c.Actor, c.VHost
	b.mu.Lock()
	if _, ok := b.vhosts[name]; ok {
		b.mu.Unlock()
		return nil
	}
	v := newVHost(b, name)
	if b.tracedGone[name] {
		v.tracing.Store(true)
		delete(b.tracedGone, name)
	}
	b.vhosts[name] = v
	b.mu.Unlock()
	err := b.save()
	if b.EventsEnabled() {
		// In the order RabbitMQ 4.3 creates them.
		for _, n := range []string{"", "amq.direct", "amq.topic", "amq.match", "amq.headers", "amq.fanout", TraceExchange} {
			if e, ok := v.Exchange(n); ok {
				v.emitExchangeCreated(actor, e)
			}
		}
		b.emitVHostCreated(actor, v)
	}
	return err
}

func (b *Broker) emitVHostCreated(actor string, v *VHost) {
	m := v.Metadata()
	dqt := m.DefaultQueueType
	if dqt == "" {
		dqt = "classic"
	}
	tags := make([]any, len(m.Tags))
	for i, t := range m.Tags {
		tags[i] = t
	}
	b.Emit("vhost.created", actor, model.Table{
		"name": v.Name, "description": m.Description, "tags": tags,
		"default_queue_type": dqt, "tracing": v.Tracing(), "protected_from_deletion": false,
		"cluster_state": model.Table{b.cfg.NodeName: "running"},
		"metadata": fmt.Sprintf("#{description => %s,tags => [%s],default_queue_type => %s}",
			erlangBinary(m.Description), strings.Join(m.Tags, ","), erlangBinary(dqt)),
	})
}

// ErrVHostNotFound is returned for operations on a missing virtual host.
var ErrVHostNotFound = errors.New("broker: vhost not found")

// DeleteVHost removes a virtual host, its queues (including their durable
// message logs) and every permission granted on it.
func (b *Broker) DeleteVHost(name string) error { return b.DeleteVHostAs(InternalActor, name) }

// DeleteVHostAs deletes a virtual host on behalf of a user, who is named in
// the events.
func (b *Broker) DeleteVHostAs(actor, name string) error {
	if _, ok := b.VHost(name); !ok {
		return ErrVHostNotFound
	}
	return b.exec(&command{Op: opVHostDelete, Actor: actor, VHost: name})
}

func applyVHostDelete(b *Broker, c *command) error {
	actor, name := c.Actor, c.VHost
	b.mu.Lock()
	v, ok := b.vhosts[name]
	if !ok {
		b.mu.Unlock()
		return ErrVHostNotFound
	}
	delete(b.vhosts, name)
	if v.Tracing() {
		if b.tracedGone == nil {
			b.tracedGone = map[string]bool{}
		}
		b.tracedGone[name] = true
	}
	b.mu.Unlock()
	v.clearParameters(actor)
	for _, q := range v.Queues() {
		v.removeQueue(actor, q.Name)
	}
	v.delayed.close(true)
	v.retained.close(true)
	v.Close()
	b.notifyChange(Change{Kind: VHostDeleted, VHost: name})
	if b.auth != nil {
		if b.EventsEnabled() {
			for _, u := range b.auth.List() {
				for _, p := range u.Permissions {
					if p.VHost == name {
						b.Emit("permission.deleted", actor, model.Table{"user": u.Name, "vhost": name})
					}
				}
			}
		}
		b.auth.DeleteVHostPermissions(name)
	}
	if b.EventsEnabled() {
		exchanges := v.Exchanges()
		slices.SortFunc(exchanges, func(x, y *Exchange) int { return strings.Compare(x.Name, y.Name) })
		for _, e := range exchanges {
			v.emitExchangeDeleted(actor, e.Name)
		}
		b.Emit("vhost.deleted", actor, model.Table{"name": name})
		b.Emit("vhost.down", internalAs(actor), model.Table{"name": name, "node": b.cfg.NodeName})
	}
	return b.save()
}

// RegisterConnection adds a client connection to the management registry.
func (b *Broker) RegisterConnection(info ConnectionInfo) uint64 {
	b.mu.Lock()
	id := b.registerLocked(&info)
	b.mu.Unlock()
	b.stats.ConnectionsOpened.Add(1)
	return id
}

func (b *Broker) registerLocked(info *ConnectionInfo) uint64 {
	id := b.nextConn.Add(1)
	info.ID = id
	if info.Since.IsZero() {
		info.Since = time.Now()
	}
	b.conns[id] = info
	return id
}

// UpdateConnection updates mutable connection fields.
func (b *Broker) UpdateConnection(id uint64, fn func(*ConnectionInfo)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if c, ok := b.conns[id]; ok {
		fn(c)
	}
}

// CloseConnection force-closes a registered connection by ID. It reports
// false when the connection does not exist or cannot be closed remotely.
func (b *Broker) CloseConnection(id uint64, reason string) bool {
	b.mu.RLock()
	c, ok := b.conns[id]
	var fn func(string)
	if ok {
		fn = c.Close
	}
	b.mu.RUnlock()
	if fn == nil {
		return false
	}
	go fn(reason)
	return true
}

// UnregisterConnection removes a connection from the registry.
func (b *Broker) UnregisterConnection(id uint64) {
	b.mu.Lock()
	_, ok := b.conns[id]
	delete(b.conns, id)
	b.mu.Unlock()
	if ok {
		b.stats.ConnectionsClosed.Add(1)
	}
}

// RegisterSubscription adds a protocol subscription or link to the registry.
func (b *Broker) RegisterSubscription(info SubscriptionInfo) string {
	id := fmt.Sprintf("sub-%d", b.nextSub.Add(1))
	info.ID = id
	if info.State == "" {
		info.State = "running"
	}
	if info.Since.IsZero() {
		info.Since = time.Now()
	}
	b.mu.Lock()
	b.subs[id] = info
	b.mu.Unlock()
	return id
}

// UnregisterSubscription removes a subscription from the registry.
func (b *Broker) UnregisterSubscription(id string) {
	if id == "" {
		return
	}
	b.mu.Lock()
	delete(b.subs, id)
	b.mu.Unlock()
}

// Subscriptions returns subscriptions, optionally filtered by protocol.
func (b *Broker) Subscriptions(protocol string) []SubscriptionInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]SubscriptionInfo, 0, len(b.subs))
	for _, s := range b.subs {
		if protocol == "" || s.Protocol == protocol {
			out = append(out, s)
		}
	}
	return out
}

// Connections returns a snapshot of registered connections.
func (b *Broker) Connections() []ConnectionInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]ConnectionInfo, 0, len(b.conns))
	alarm := b.alarms.Active()
	for _, c := range b.conns {
		info := *c
		// As in RabbitMQ: "blocked" once a publish stopped the connection,
		// "blocking" while an alarm waits for it to publish.
		if info.State == "running" {
			if info.Blocked != nil && info.Blocked() {
				info.State = "blocked"
			} else if alarm {
				info.State = "blocking"
			}
		}
		out = append(out, info)
	}
	return out
}

// Close shuts down all vhosts and queues.
func (b *Broker) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	close(b.alarmStop)
	if b.events != nil {
		close(b.events.stop)
	}
	vhosts := make([]*VHost, 0, len(b.vhosts))
	for _, v := range b.vhosts {
		vhosts = append(vhosts, v)
	}
	b.mu.Unlock()
	for _, v := range vhosts {
		v.Close()
	}
	_ = b.save()
	// Connections still shutting down (an exclusive queue deleted when its
	// connection closes, for example) must not rewrite metadata after the
	// final snapshot, nor touch a data directory that may be gone.
	b.saveMu.Lock()
	b.saved = true
	b.saveMu.Unlock()
}

// Snapshot returns a copy of the current metadata.
func (b *Broker) Snapshot() Snapshot { return b.snapshot() }

// Import merges a snapshot into the broker, creating missing objects.
func (b *Broker) Import(snap Snapshot) error {
	for _, vs := range snap.VHosts {
		if vs.Name == "" {
			continue
		}
		if _, ok := b.VHost(vs.Name); !ok {
			if err := b.DeclareVHost(vs.Name); err != nil {
				return err
			}
		}
		v, _ := b.VHost(vs.Name)
		for _, p := range vs.Policies {
			if err := v.SetPolicy(p); err != nil {
				return err
			}
		}
		for _, p := range vs.OperatorPolicies {
			if err := v.SetOperatorPolicy(p); err != nil {
				return err
			}
		}
		missing := func(name string) bool {
			_, ok := v.Exchange(name)
			return strings.HasPrefix(name, "amq.") && !ok
		}
		for _, es := range vs.Exchanges {
			if es.Name == "" || missing(es.Name) {
				continue
			}
			if _, err := v.DeclareExchange(es.Name, es.Type, false, es.Durable, es.AutoDelete, es.Internal, es.Args); err != nil {
				return err
			}
		}
		for _, qs := range vs.Queues {
			if _, err := v.DeclareQueue(qs.Name, false, qs.Durable, qs.Exclusive, qs.AutoDelete, qs.Args, ""); err != nil {
				return err
			}
		}
		for _, es := range vs.Exchanges {
			if missing(es.Name) {
				continue
			}
			for _, bs := range es.Bindings {
				switch {
				case len(bs.Destination) > 6 && bs.Destination[:6] == "queue:":
					if err := v.BindQueue(bs.Destination[6:], es.Name, bs.RoutingKey, bs.Args); err != nil {
						return err
					}
				case len(bs.Destination) > 9 && bs.Destination[:9] == "exchange:":
					if err := v.BindExchange(bs.Destination[9:], es.Name, bs.RoutingKey, bs.Args); err != nil {
						return err
					}
				}
			}
		}
	}
	return b.save()
}

// Save persists the metadata snapshot.
func (b *Broker) Save() error { return b.save() }

func (b *Broker) save() error {
	if b.Clustered() {
		// The replicated log keeps the metadata of a cluster.
		return nil
	}
	b.saveMu.Lock()
	defer b.saveMu.Unlock()
	if b.saved {
		return nil
	}
	return b.store.SaveJSON("meta.json", b.snapshot())
}

// Snapshot is the persisted broker metadata.
type Snapshot struct {
	Version     int             `json:"version"`
	ClusterName string          `json:"cluster_name,omitempty"`
	VHosts      []VHostSnapshot `json:"vhosts"`
}

// VHostSnapshot is the persisted metadata for one vhost.
type VHostSnapshot struct {
	Name     string        `json:"name"`
	Metadata VHostMetadata `json:"metadata,omitempty"`
	Policies []Policy      `json:"policies,omitempty"`
	// OperatorPolicies are kept with the vhost but, as in RabbitMQ, not
	// exported in definitions.
	OperatorPolicies []Policy           `json:"operator_policies,omitempty"`
	Limits           map[string]int64   `json:"limits,omitempty"`
	Tracing          bool               `json:"tracing,omitempty"`
	Parameters       []Parameter        `json:"parameters,omitempty"`
	Exchanges        []ExchangeSnapshot `json:"exchanges"`
	Queues           []QueueSnapshot    `json:"queues"`
}

// ExchangeSnapshot is the persisted metadata for one exchange.
type ExchangeSnapshot struct {
	Name       string            `json:"name"`
	Type       string            `json:"type"`
	Durable    bool              `json:"durable"`
	AutoDelete bool              `json:"auto_delete"`
	Internal   bool              `json:"internal"`
	Args       model.Table       `json:"arguments,omitempty"`
	Bindings   []BindingSnapshot `json:"bindings,omitempty"`
}

// BindingSnapshot is a persisted binding.
type BindingSnapshot struct {
	Destination string      `json:"destination"`
	RoutingKey  string      `json:"routing_key"`
	Args        model.Table `json:"arguments,omitempty"`
}

// QueueSnapshot is the persisted metadata for one queue.
type QueueSnapshot struct {
	Name       string      `json:"name"`
	Durable    bool        `json:"durable"`
	Exclusive  bool        `json:"exclusive"`
	AutoDelete bool        `json:"auto_delete"`
	Args       model.Table `json:"arguments,omitempty"`
}

func (b *Broker) snapshot() Snapshot {
	b.mu.RLock()
	snap := Snapshot{Version: 1, ClusterName: b.clusterName}
	b.mu.RUnlock()
	for _, v := range b.VHosts() {
		vs := VHostSnapshot{Name: v.Name, Metadata: v.Metadata(), Policies: v.Policies(),
			OperatorPolicies: v.OperatorPolicies(), Limits: v.Limits(), Tracing: v.Tracing(),
			Parameters: v.Parameters("")}
		for _, q := range v.Queues() {
			// Like RabbitMQ, only durable, non-exclusive queues survive a
			// restart.
			if q.Exclusive || !q.Durable {
				continue
			}
			vs.Queues = append(vs.Queues, QueueSnapshot{
				Name: q.Name, Durable: q.Durable, Exclusive: q.Exclusive,
				AutoDelete: q.AutoDelete, Args: q.Args,
			})
		}
		for _, e := range v.Exchanges() {
			if e.Name == "" || !e.Durable {
				continue
			}
			es := ExchangeSnapshot{
				Name: e.Name, Type: e.Type, Durable: e.Durable,
				AutoDelete: e.AutoDelete, Internal: e.Internal, Args: e.Args,
			}
			for _, bind := range e.bindingsSnapshot() {
				// A binding is durable only when both ends are durable.
				dest := ""
				if bind.Queue != nil && bind.Queue.Durable && !bind.Queue.Exclusive {
					dest = "queue:" + bind.Queue.Name
				} else if bind.Exchange != nil && bind.Exchange.Durable {
					dest = "exchange:" + bind.Exchange.Name
				}
				if dest != "" {
					es.Bindings = append(es.Bindings, BindingSnapshot{
						Destination: dest, RoutingKey: bind.RoutingKey, Args: bind.Args,
					})
				}
			}
			vs.Exchanges = append(vs.Exchanges, es)
		}
		snap.VHosts = append(snap.VHosts, vs)
	}
	return snap
}

func (b *Broker) restore(snap Snapshot) error {
	maxID := uint64(0)
	b.clusterName = snap.ClusterName
	for _, vs := range snap.VHosts {
		v := newVHost(b, vs.Name)
		v.meta = vs.Metadata
		v.limits = vs.Limits
		v.tracing.Store(vs.Tracing)
		for _, p := range vs.Parameters {
			if v.params == nil {
				v.params = map[string]map[string]json.RawMessage{}
			}
			if v.params[p.Component] == nil {
				v.params[p.Component] = map[string]json.RawMessage{}
			}
			v.params[p.Component][p.Name] = p.Value
		}
		for _, p := range vs.Policies {
			p := p
			p.Definition = model.TableFromJSON(p.Definition)
			v.policies[p.Name] = &p
		}
		for _, p := range vs.OperatorPolicies {
			p := p
			p.Definition = model.TableFromJSON(p.Definition)
			v.opPolicies[p.Name] = &p
		}
		b.vhosts[vs.Name] = v
		// Exchanges first.
		for _, es := range vs.Exchanges {
			if es.Name == "" || !es.Durable {
				continue
			}
			if _, builtin := v.exchanges[es.Name]; strings.HasPrefix(es.Name, "amq.") && !builtin {
				// The exchange of a plugin that is now disabled, such as
				// amq.rabbitmq.event: it is dropped with its bindings.
				continue
			}
			e := newExchange(v, es.Name, es.Type, es.Durable, es.AutoDelete, es.Internal, model.TableFromJSON(es.Args))
			v.exchanges[es.Name] = e
			v.applyExchangePolicy(e)
		}
		// Queues, recovering durable logs.
		for _, qs := range vs.Queues {
			if qs.Exclusive || !qs.Durable {
				continue
			}
			q, err := newQueue(v, qs.Name, qs.Durable, qs.Exclusive, qs.AutoDelete, model.TableFromJSON(qs.Args), "")
			if err != nil {
				return err
			}
			v.queues[qs.Name] = q
			v.applyQueuePolicy(q)
			q.mu.Lock()
			q.eachReadyLocked(func(e *model.Entry) {
				if e.ID > maxID {
					maxID = e.ID
				}
			})
			for _, e := range q.unacked {
				if e.ID > maxID {
					maxID = e.ID
				}
			}
			q.mu.Unlock()
		}
		// Bindings after queues and exchanges exist.
		for _, es := range vs.Exchanges {
			ex, ok := v.exchanges[es.Name]
			if !ok {
				continue
			}
			for _, bs := range es.Bindings {
				bs.Args = model.TableFromJSON(bs.Args)
				if len(bs.Destination) > 6 && bs.Destination[:6] == "queue:" {
					if q, ok := v.queues[bs.Destination[6:]]; ok {
						ex.BindQueue(q, bs.RoutingKey, bs.Args)
					}
				} else if len(bs.Destination) > 9 && bs.Destination[:9] == "exchange:" {
					if dst, ok := v.exchanges[bs.Destination[9:]]; ok {
						ex.BindExchange(dst, bs.RoutingKey, bs.Args)
					}
				}
			}
		}
		if err := v.delayed.recover(); err != nil {
			return err
		}
		if err := v.retained.recover(); err != nil {
			return err
		}
	}
	if maxID >= b.nextID.Load() {
		b.nextID.Store(maxID + 1)
	}
	return nil
}
