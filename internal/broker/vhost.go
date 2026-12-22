package broker

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// VHost isolates exchanges and queues, mirroring an AMQP virtual host.
type VHost struct {
	Name   string
	broker *Broker

	// Metadata shown by the management API and kept in definitions.
	meta VHostMetadata
	// tracing is on while the firehose tracer copies messages to
	// amq.rabbitmq.trace.
	tracing atomic.Bool

	mu        sync.RWMutex
	exchanges map[string]*Exchange
	queues    map[string]*Queue
	policies  map[string]*Policy
	// opPolicies are the operator policies, which cap user policies.
	opPolicies map[string]*Policy
	closed     bool
	// limits holds max-connections and max-queues; creating counts queues
	// being created, so concurrent declarations cannot pass max-queues.
	limits   map[string]int64
	creating int
	// params holds the runtime parameters by component and name.
	params map[string]map[string]json.RawMessage

	// replies maps direct reply-to address ids to their consumers.
	replies sync.Map
	// delayed holds the messages of delayed message exchanges.
	delayed *delayedMessages
	// retained holds the vhost's MQTT retained messages.
	retained *retainedStore
}

func newVHost(b *Broker, name string) *VHost {
	v := &VHost{
		Name:       name,
		broker:     b,
		exchanges:  make(map[string]*Exchange),
		queues:     make(map[string]*Queue),
		policies:   make(map[string]*Policy),
		opPolicies: make(map[string]*Policy),
	}
	v.delayed = newDelayedMessages(v)
	v.retained = newRetainedStore(v)
	v.ensureBuiltins()
	return v
}

func (v *VHost) ensureBuiltins() {
	builtins := []struct {
		name     string
		typ      string
		internal bool
	}{
		{"", "direct", false},
		{"amq.direct", "direct", false},
		{"amq.fanout", "fanout", false},
		{"amq.topic", "topic", false},
		{"amq.headers", "headers", false},
		{"amq.match", "headers", false},
		{TraceExchange, "topic", true},
	}
	if v.broker.cfg.EventExchange && v.Name == v.broker.cfg.DefaultVHost {
		builtins = append(builtins, struct {
			name     string
			typ      string
			internal bool
		}{EventExchange, "topic", true})
	}
	for _, b := range builtins {
		if _, ok := v.exchanges[b.name]; !ok {
			v.exchanges[b.name] = newExchange(v, b.name, b.typ, true, false, b.internal, model.Table{})
		}
	}
}

// VHostMetadata is the descriptive metadata of a virtual host.
type VHostMetadata struct {
	Description      string   `json:"description,omitempty"`
	Tags             []string `json:"tags,omitempty"`
	DefaultQueueType string   `json:"default_queue_type,omitempty"`
}

// Metadata returns the vhost metadata.
func (v *VHost) Metadata() VHostMetadata {
	v.mu.RLock()
	defer v.mu.RUnlock()
	m := v.meta
	m.Tags = append([]string(nil), v.meta.Tags...)
	return m
}

// SetMetadata replaces the vhost metadata and persists it.
func (v *VHost) SetMetadata(m VHostMetadata) error {
	return v.broker.exec(&command{Op: opVHostMetadata, VHost: v.Name, Metadata: &m})
}

func applyVHostMetadata(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	v.mu.Lock()
	v.meta = *c.Metadata
	v.mu.Unlock()
	return b.save()
}

// Exchange looks up an exchange.
func (v *VHost) Exchange(name string) (*Exchange, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	e, ok := v.exchanges[name]
	return e, ok
}

// Queue looks up a queue.
func (v *VHost) Queue(name string) (*Queue, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	q, ok := v.queues[name]
	return q, ok
}

// QueueFor looks up a queue on behalf of a connection. It fails with
// RESOURCE_LOCKED when the queue is exclusive to a different connection, as
// RabbitMQ does for consume, get, purge, delete and bind operations.
func (v *VHost) QueueFor(name, owner string) (*Queue, *Error) {
	q, ok := v.Queue(name)
	if !ok {
		return nil, errf(CodeNotFound, "no queue '%s' in vhost '%s'", name, v.Name)
	}
	if !q.ownedBy(owner) {
		return nil, errf(CodeResourceLocked, "cannot obtain exclusive access to locked queue '%s' in vhost '%s'. It could be originally declared on another connection or the exclusive property value does not match that of the original declaration.", name, v.Name)
	}
	return q, nil
}

// QueueForUse is QueueFor for consuming, getting and purging, which also
// need the queue's node: when it is down the queue's process is stopped.
func (v *VHost) QueueForUse(name, owner string) (*Queue, *Error) {
	q, err := v.QueueFor(name, owner)
	if err != nil {
		return nil, err
	}
	if q.remote != nil && !q.remote.available() || q.qq != nil && !q.qq.available() {
		return nil, stoppedError(q)
	}
	return q, nil
}

// ownedBy reports whether a connection may use the queue: any may, unless
// the queue is exclusive to another. The owner of an exclusive queue is a
// connection of the queue's node.
func (q *Queue) ownedBy(owner string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.Exclusive || (q.Owner == owner && q.remote == nil)
}

// DeclareExchange creates an exchange or validates an existing declaration.
func (v *VHost) DeclareExchange(name, typ string, passive, durable, autoDelete, internal bool, args model.Table) (*Exchange, *Error) {
	return v.declareExchange(InternalActor, name, typ, passive, durable, autoDelete, internal, args)
}

func (v *VHost) declareExchange(actor, name, typ string, passive, durable, autoDelete, internal bool, args model.Table) (*Exchange, *Error) {
	if name == "" {
		return nil, errf(CodeAccessRefused, "the default exchange cannot be declared")
	}
	if typ == "" {
		typ = "direct"
	}
	switch typ {
	case "direct", "fanout", "topic", "headers", DelayedExchangeType, ModulusHashType, LocalRandomType:
	case ConsistentHashType:
		if !v.broker.cfg.ConsistentHashExchange {
			return nil, errf(CodeCommandInvalid, "unknown exchange type %q", typ)
		}
	case FederationUpstreamType:
		if !v.broker.cfg.Federation {
			return nil, errf(CodeCommandInvalid, "unknown exchange type %q", typ)
		}
	default:
		return nil, errf(CodeCommandInvalid, "unknown exchange type %q", typ)
	}
	if strings.HasPrefix(name, "amq.") {
		v.mu.RLock()
		existing, ok := v.exchanges[name]
		v.mu.RUnlock()
		if !ok {
			return nil, errf(CodeAccessRefused, "exchange name %q is reserved", name)
		}
		if passive {
			return existing, nil
		}
		if err := v.assertExchangeEquivalent(existing, typ, durable, autoDelete, internal, args); err != nil {
			return nil, err
		}
		return existing, nil
	}
	v.mu.RLock()
	existing, ok := v.exchanges[name]
	v.mu.RUnlock()
	if ok {
		if passive {
			return existing, nil
		}
		if err := v.assertExchangeEquivalent(existing, typ, durable, autoDelete, internal, args); err != nil {
			return nil, err
		}
		v.applyExchangePolicy(existing)
		return existing, nil
	}
	if passive {
		return nil, errf(CodeNotFound, "no exchange '%s' in vhost '%s'", name, v.Name)
	}
	if typ == ConsistentHashType {
		if err := validateHashArgs(args); err != nil {
			return nil, err
		}
	}
	if typ == FederationUpstreamType {
		if err := validateFederationUpstreamArgs(args); err != nil {
			return nil, err
		}
	}
	if typ == DelayedExchangeType {
		// Like the plugin, only a new exchange is validated.
		if err := validateDelayedType(args); err != nil {
			return nil, err
		}
	}
	err := v.broker.exec(&command{Op: opExchangeDeclare, Actor: actor, VHost: v.Name, Name: name, Type: typ,
		Durable: durable, AutoDelete: autoDelete, Internal: internal, Args: wireTable{args}})
	if err != nil {
		return nil, amqpErr(err)
	}
	e, ok := v.Exchange(name)
	if !ok {
		return nil, errf(CodeNotFound, "no exchange '%s' in vhost '%s'", name, v.Name)
	}
	return e, nil
}

func applyExchangeDeclare(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	v.mu.RLock()
	existing, ok := v.exchanges[c.Name]
	v.mu.RUnlock()
	if ok {
		// Declared meanwhile by another client.
		if err := v.assertExchangeEquivalent(existing, c.Type, c.Durable, c.AutoDelete, c.Internal, c.Args.T); err != nil {
			return err
		}
		return nil
	}
	e := newExchange(v, c.Name, c.Type, c.Durable, c.AutoDelete, c.Internal, c.Args.T)
	v.applyExchangePolicy(e)
	v.mu.Lock()
	v.exchanges[c.Name] = e
	v.mu.Unlock()
	v.broker.save()
	v.emitExchangeCreated(c.Actor, e)
	return nil
}

// DeleteExchange removes an exchange.
func (v *VHost) DeleteExchange(name string, ifUnused bool) *Error {
	return v.deleteExchange(InternalActor, name, ifUnused)
}

func (v *VHost) deleteExchange(actor, name string, ifUnused bool) *Error {
	return amqpErr(v.broker.exec(&command{Op: opExchangeDelete, Actor: actor, VHost: v.Name, Name: name, IfUnused: ifUnused}))
}

func applyExchangeDelete(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	actor, name, ifUnused := c.Actor, c.Name, c.IfUnused
	v.mu.Lock()
	e, ok := v.exchanges[name]
	if !ok {
		v.mu.Unlock()
		return errf(CodeNotFound, "no exchange '%s' in vhost '%s'", name, v.Name)
	}
	if name == "" || strings.HasPrefix(name, "amq.") {
		v.mu.Unlock()
		return errf(CodeAccessRefused, "exchange %q cannot be deleted", name)
	}
	if ifUnused && e.hasBindings() {
		v.mu.Unlock()
		return errf(CodePreconditionFail, "exchange %q is in use", name)
	}
	delete(v.exchanges, name)
	v.mu.Unlock()

	// Remove exchange-to-exchange bindings pointing at this exchange.
	v.mu.RLock()
	all := make([]*Exchange, 0, len(v.exchanges))
	for _, other := range v.exchanges {
		all = append(all, other)
	}
	v.mu.RUnlock()
	for _, other := range all {
		if len(other.removeDestination(nil, e)) > 0 {
			v.maybeAutoDeleteExchange(actor, other)
		}
	}
	v.broker.save()
	if v.broker.EventsEnabled() {
		v.emitExchangeDeletion(actor, name)
	}
	return nil
}

// emitExchangeDeletion publishes the events of a deleted exchange. RabbitMQ
// 4.3 marks the deletion in progress with a runtime parameter.
func (v *VHost) emitExchangeDeletion(actor, name string) {
	mark := func() model.Table {
		return model.Table{"component": "exchange-delete-in-progress", "name": name, "vhost": v.Name}
	}
	v.broker.Emit("parameter.set", actor, mark())
	v.emitExchangeDeleted(actor, name)
	v.broker.Emit("parameter.cleared", actor, mark())
}

// maybeAutoDeleteExchange deletes an auto-delete exchange once its last
// binding has gone, however the binding was removed.
func (v *VHost) maybeAutoDeleteExchange(actor string, e *Exchange) {
	if e.AutoDelete && !e.hasBindings() {
		v.deleteExchangeIfAuto(actor, e)
	}
}

// DeclareQueue creates a queue or validates an existing declaration.
func (v *VHost) DeclareQueue(name string, passive, durable, exclusive, autoDelete bool, args model.Table, owner string) (*Queue, *Error) {
	return v.declareQueue(InternalActor, name, passive, durable, exclusive, autoDelete, args, owner, true, "")
}

// DeclarePluginQueue declares a queue for a protocol plugin as RabbitMQ's
// MQTT plugin does: its arguments are kept as given, without x-queue-type,
// and kind, when set, is the type it reports.
func (v *VHost) DeclarePluginQueue(name string, durable, exclusive bool, args model.Table, owner, kind string) (*Queue, *Error) {
	return v.declareQueue(InternalActor, name, false, durable, exclusive, false, args, owner, false, kind)
}

func (v *VHost) declareQueue(actor, name string, passive, durable, exclusive, autoDelete bool, args model.Table, owner string, typed bool, kind string) (*Queue, *Error) {
	generated := false
	if name == "" {
		// Server-named queues keep the flags the client asked for.
		name = randomQueueName()
		generated = true
	}
	// Queues a protocol plugin declares are named by the server, which may
	// use the reserved prefix (amq.dyn- queues of AMQP 1.0 dynamic links).
	if strings.HasPrefix(name, "amq.") && !generated && typed {
		if _, ok := v.Queue(name); !ok {
			return nil, errf(CodeAccessRefused, "queue name %q is reserved", name)
		}
	}
	if !passive && typed {
		args = v.withQueueType(args)
	}
	v.mu.RLock()
	existing, ok := v.queues[name]
	v.mu.RUnlock()
	if ok {
		if !existing.ownedBy(owner) {
			return nil, queueLocked(v, name)
		}
		if existing.remote != nil && !existing.remote.available() {
			return nil, stoppedError(existing)
		}
		if passive {
			existing.Touch()
			return existing, nil
		}
		// Like RabbitMQ, an existing queue is checked for equivalence only;
		// its arguments were validated when it was created.
		if err := v.assertQueueEquivalent(existing, durable, exclusive, autoDelete, args); err != nil {
			return nil, err
		}
		v.applyQueuePolicy(existing)
		existing.Touch()
		v.broker.stats.QueuesDeclared.Add(1)
		return existing, nil
	}
	if passive {
		return nil, errf(CodeNotFound, "no queue '%s' in vhost '%s'", name, v.Name)
	}
	if err := validateQueueArgs(v.Name, name, args); err != nil {
		return nil, err
	}
	if strArg(args["x-queue-type"]) == "stream" {
		if err := validateStream(v.Name, name, durable, exclusive, autoDelete, args); err != nil {
			return nil, err
		}
	}
	var members []string
	if v.broker.groupHost() != nil {
		switch strArg(args["x-queue-type"]) {
		case "quorum":
			members = v.broker.quorumMembers(args)
		case "stream":
			members = v.broker.streamMembers(args)
		}
	}
	err := v.broker.exec(&command{Op: opQueueDeclare, Actor: actor, VHost: v.Name, Name: name,
		Durable: durable, Exclusive: exclusive, AutoDelete: autoDelete, Args: wireTable{args},
		Owner: owner, Kind: kind, Home: v.broker.self(), Inc: v.broker.incarnation(), Members: members,
		Initial: members})
	if err != nil {
		return nil, amqpErr(err)
	}
	q, ok := v.Queue(name)
	if !ok {
		return nil, errf(CodeNotFound, "no queue '%s' in vhost '%s'", name, v.Name)
	}
	if q.qq != nil {
		// As in RabbitMQ, the declaration returns once the queue runs.
		q.qq.waitTarget(10 * time.Second)
	}
	return q, nil
}

func applyQueueDeclare(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	name, args := c.Name, c.Args.T
	counted := !isQuiet(c.Actor)
	v.mu.RLock()
	existing, ok := v.queues[name]
	v.mu.RUnlock()
	if ok {
		// Declared meanwhile by another client.
		if existing.Exclusive && (existing.Owner != c.Owner || existing.Home != c.Home) {
			return queueLocked(v, name)
		}
		if err := v.assertQueueEquivalent(existing, c.Durable, c.Exclusive, c.AutoDelete, args); err != nil {
			return err
		}
		v.applyQueuePolicy(existing)
		if counted {
			existing.Touch()
			b.stats.QueuesDeclared.Add(1)
		}
		return nil
	}
	v.mu.Lock()
	if limit, ok := v.limitLocked(LimitMaxQueues); ok && int64(len(v.queues)+v.creating) >= limit {
		v.mu.Unlock()
		return queueLimitError(v, name, limit)
	}
	v.creating++
	v.mu.Unlock()
	var q *Queue
	var qerr *Error
	isStream := strArg(args["x-queue-type"]) == "stream"
	member := slices.Contains(c.Members, b.self())
	if len(c.Members) > 0 && !isStream {
		q = newQuorumFront(v, name, c, args)
	} else if len(c.Members) > 0 && member {
		// A replica of a stream keeps its own log.
		q, qerr = newQueueInc(v, name, c.Inc, c.Durable, c.Exclusive, c.AutoDelete, args, c.Owner)
	} else if r := b.remoteLink(); r != nil && c.Home != "" && c.Home != b.self() {
		q = newRemoteQueue(v, r, name, c.Home, c.Durable, c.Exclusive, c.AutoDelete, args, c.Owner)
		q.Inc = c.Inc
	} else {
		q, qerr = newQueueInc(v, name, c.Inc, c.Durable, c.Exclusive, c.AutoDelete, args, c.Owner)
	}
	if qerr == nil {
		q.Kind = c.Kind
		q.Home = c.Home
		v.applyQueuePolicy(q)
		if len(c.Members) > 0 {
			initial := c.Initial
			if initial == nil {
				initial = c.Members
			}
			switch {
			case !isStream:
				newQuorum(b, q, c.Members, initial, c.Origin == b.self() && c.Home == b.self())
			case member && q.stream != nil:
				q.replicatedStream = true
				newStreamGroup(b, q, c.Members, initial, c.Origin == b.self() && c.Home == b.self())
			default:
				q.replicatedStream = true // a node that is not a replica
			}
		}
	}
	v.mu.Lock()
	v.creating--
	if qerr == nil {
		v.queues[name] = q
	}
	v.mu.Unlock()
	if qerr != nil {
		return qerr
	}
	if counted {
		b.stats.QueuesDeclared.Add(1)
		b.stats.QueuesCreated.Add(1)
	}
	v.broker.save()
	v.emitQueueCreated(c.Actor, q)
	return nil
}

// DeleteQueue removes a queue and all of its bindings.
func (v *VHost) DeleteQueue(name string, ifUnused, ifEmpty bool) *Error {
	return v.deleteQueue(InternalActor, name, ifUnused, ifEmpty)
}

func (v *VHost) deleteQueue(actor, name string, ifUnused, ifEmpty bool) *Error {
	q, ok := v.Queue(name)
	if !ok {
		return errf(CodeNotFound, "no queue '%s' in vhost '%s'", name, v.Name)
	}
	if q.remote != nil && !q.remote.available() {
		// RabbitMQ closes the connection with the bare reply name.
		return &Error{Code: CodeInternalError}
	}
	// Consumers and messages are the state of the queue's own node.
	if ifUnused && q.HasConsumers() {
		return errf(CodePreconditionFail, "queue %q is in use", name)
	}
	if ifEmpty {
		ready, unacked := q.Depth()
		if ready > 0 || unacked > 0 {
			return errf(CodePreconditionFail, "queue %q is not empty", name)
		}
	}
	return amqpErr(v.broker.exec(&command{Op: opQueueDelete, Actor: actor, VHost: v.Name, Name: name}))
}

func applyQueueDelete(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	if q, ok := v.Queue(c.Name); ok && c.Inc != "" && q.Inc != c.Inc {
		// A later queue of the same name.
		return errf(CodeNotFound, "no queue '%s' in vhost '%s'", c.Name, v.Name)
	}
	if !v.removeQueue(c.Actor, c.Name) {
		return errf(CodeNotFound, "no queue '%s' in vhost '%s'", c.Name, v.Name)
	}
	return nil
}

// removeQueue deletes a queue with its bindings and messages. It reports
// whether the queue existed.
func (v *VHost) removeQueue(actor, name string) bool {
	v.mu.Lock()
	q, ok := v.queues[name]
	if !ok {
		v.mu.Unlock()
		return false
	}
	delete(v.queues, name)
	if !isQuiet(actor) {
		v.broker.stats.QueuesDeleted.Add(1)
	}
	v.mu.Unlock()

	if q.qq != nil {
		// Its replicated state goes with it.
		q.mu.Lock()
		q.closed = true
		q.mu.Unlock()
		q.qq.close(true)
	} else {
		if q.stream != nil && q.stream.rep != nil {
			q.stream.rep.close(true)
		}
		q.Close()
	}
	v.mu.RLock()
	exchanges := make([]*Exchange, 0, len(v.exchanges))
	for _, e := range v.exchanges {
		exchanges = append(exchanges, e)
	}
	v.mu.RUnlock()
	slices.SortFunc(exchanges, func(x, y *Exchange) int { return strings.Compare(x.Name, y.Name) })
	for _, e := range exchanges {
		if removed := e.removeDestination(q, nil); len(removed) > 0 {
			// RabbitMQ reports the bindings removed with the queue.
			for _, b := range removed {
				v.emitBinding("binding.deleted", internalAs(actor), e, b)
			}
			v.maybeAutoDeleteExchange(actor, e)
		}
	}
	switch {
	case q.remote != nil, q.qq != nil:
		// Its messages are on its own node, or in its group.
	case q.stream != nil:
		_ = v.broker.store.DeleteStream(v.Name, q.storeName())
	case q.Durable:
		_ = v.broker.store.DeleteQueue(v.Name, q.storeName())
	}
	v.broker.save()
	v.emitQueueDeleted(actor, q)
	return true
}

// DeleteExclusive removes all exclusive queues owned by a connection.
func (v *VHost) DeleteExclusive(owner string) {
	if owner == "" {
		return
	}
	v.mu.RLock()
	var names []string
	for name, q := range v.queues {
		if q.Exclusive && q.ownedBy(owner) {
			names = append(names, name)
		}
	}
	v.mu.RUnlock()
	for _, name := range names {
		_ = v.deleteQueue(InternalActor, name, false, false)
	}
}

// PurgeQueue removes ready messages from a queue.
func (v *VHost) PurgeQueue(name string) (int, *Error) {
	q, ok := v.Queue(name)
	if !ok {
		return 0, errf(CodeNotFound, "no queue '%s' in vhost '%s'", name, v.Name)
	}
	return q.Purge(), nil
}

// BindQueue creates a queue binding.
func (v *VHost) BindQueue(queueName, exchangeName, routingKey string, args model.Table) *Error {
	return v.bindQueue(InternalActor, queueName, exchangeName, routingKey, args)
}

func (v *VHost) bindQueue(actor, queueName, exchangeName, routingKey string, args model.Table) *Error {
	return amqpErr(v.broker.exec(&command{Op: opBind, Actor: actor, VHost: v.Name, Name: exchangeName, Dest: queueName, Key: routingKey, Args: wireTable{args}}))
}

func (v *VHost) bindQueueNow(actor, queueName, exchangeName, routingKey string, args model.Table) *Error {
	q, ok := v.Queue(queueName)
	if !ok {
		return errf(CodeNotFound, "queue %q not found", queueName)
	}
	if exchangeName == "" {
		return errDefaultExchange()
	}
	ex, ok := v.Exchange(exchangeName)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", exchangeName)
	}
	if err := ex.validateBinding(q, routingKey); err != nil {
		return err
	}
	if ex.BindQueue(q, routingKey, args) {
		v.emitBinding("binding.created", actor, ex, &Binding{Queue: q, RoutingKey: routingKey, Args: args})
	}
	v.broker.save()
	return nil
}

// UnbindQueue removes a queue binding.
func (v *VHost) UnbindQueue(queueName, exchangeName, routingKey string, args model.Table) *Error {
	return v.unbindQueue(InternalActor, queueName, exchangeName, routingKey, args)
}

func (v *VHost) unbindQueue(actor, queueName, exchangeName, routingKey string, args model.Table) *Error {
	return amqpErr(v.broker.exec(&command{Op: opUnbind, Actor: actor, VHost: v.Name, Name: exchangeName, Dest: queueName, Key: routingKey, Args: wireTable{args}}))
}

func (v *VHost) unbindQueueNow(actor, queueName, exchangeName, routingKey string, args model.Table) *Error {
	q, ok := v.Queue(queueName)
	if !ok {
		return errf(CodeNotFound, "queue %q not found", queueName)
	}
	if exchangeName == "" {
		return errDefaultExchange()
	}
	ex, ok := v.Exchange(exchangeName)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", exchangeName)
	}
	if !ex.UnbindQueue(q, routingKey, args) {
		return errf(CodeNotFound, "binding not found")
	}
	v.emitBinding("binding.deleted", actor, ex, &Binding{Queue: q, RoutingKey: routingKey, Args: args})
	v.broker.save()
	v.maybeAutoDeleteExchange(actor, ex)
	return nil
}

// BindExchange creates an exchange-to-exchange binding.
func (v *VHost) BindExchange(destination, source, routingKey string, args model.Table) *Error {
	return v.bindExchange(InternalActor, destination, source, routingKey, args)
}

func (v *VHost) bindExchange(actor, destination, source, routingKey string, args model.Table) *Error {
	return amqpErr(v.broker.exec(&command{Op: opBind, Actor: actor, VHost: v.Name, Name: source, Dest: destination, ToExchange: true, Key: routingKey, Args: wireTable{args}}))
}

func (v *VHost) bindExchangeNow(actor, destination, source, routingKey string, args model.Table) *Error {
	if destination == "" || source == "" {
		return errDefaultExchange()
	}
	dst, ok := v.Exchange(destination)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", destination)
	}
	src, ok := v.Exchange(source)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", source)
	}
	if err := src.validateBinding(nil, routingKey); err != nil {
		return err
	}
	if src.BindExchange(dst, routingKey, args) {
		v.emitBinding("binding.created", actor, src, &Binding{Exchange: dst, RoutingKey: routingKey, Args: args})
	}
	v.broker.save()
	return nil
}

// UnbindExchange removes an exchange-to-exchange binding.
func (v *VHost) UnbindExchange(destination, source, routingKey string, args model.Table) *Error {
	return v.unbindExchange(InternalActor, destination, source, routingKey, args)
}

func (v *VHost) unbindExchange(actor, destination, source, routingKey string, args model.Table) *Error {
	return amqpErr(v.broker.exec(&command{Op: opUnbind, Actor: actor, VHost: v.Name, Name: source, Dest: destination, ToExchange: true, Key: routingKey, Args: wireTable{args}}))
}

func (v *VHost) unbindExchangeNow(actor, destination, source, routingKey string, args model.Table) *Error {
	if destination == "" || source == "" {
		return errDefaultExchange()
	}
	dst, ok := v.Exchange(destination)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", destination)
	}
	src, ok := v.Exchange(source)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", source)
	}
	if !src.UnbindExchange(dst, routingKey, args) {
		return errf(CodeNotFound, "binding not found")
	}
	v.emitBinding("binding.deleted", actor, src, &Binding{Exchange: dst, RoutingKey: routingKey, Args: args})
	v.broker.save()
	v.maybeAutoDeleteExchange(actor, src)
	return nil
}

func applyBind(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	if c.ToExchange {
		return nilIfNone(v.bindExchangeNow(c.Actor, c.Dest, c.Name, c.Key, c.Args.T))
	}
	return nilIfNone(v.bindQueueNow(c.Actor, c.Dest, c.Name, c.Key, c.Args.T))
}

func applyUnbind(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	if c.ToExchange {
		return nilIfNone(v.unbindExchangeNow(c.Actor, c.Dest, c.Name, c.Key, c.Args.T))
	}
	return nilIfNone(v.unbindQueueNow(c.Actor, c.Dest, c.Name, c.Key, c.Args.T))
}

// nilIfNone turns a nil *Error into a nil error.
func nilIfNone(err *Error) error {
	if err == nil {
		return nil
	}
	return err
}

func (v *VHost) deleteExchangeIfAuto(actor string, e *Exchange) {
	v.mu.Lock()
	if v.exchanges[e.Name] == e {
		delete(v.exchanges, e.Name)
	}
	v.mu.Unlock()
	v.mu.RLock()
	all := make([]*Exchange, 0, len(v.exchanges))
	for _, other := range v.exchanges {
		all = append(all, other)
	}
	v.mu.RUnlock()
	for _, other := range all {
		if len(other.removeDestination(nil, e)) > 0 {
			v.maybeAutoDeleteExchange(actor, other)
		}
	}
	v.broker.save()
	v.emitExchangeDeleted(internalAs(actor), e.Name)
}

// PublishResult describes the outcome of routing a message.
type PublishResult struct {
	// Routed is the number of queues the message was routed to, including
	// queues that refused it. A message with Routed == 0 is unroutable.
	Routed int
	// Rejected is the number of queues that refused the message because of
	// a reject-publish overflow policy. Publisher confirms must nack it.
	Rejected int
	// RejectedQueue names the first queue that refused the message.
	RejectedQueue string
	// Queues are the queues the message was routed to.
	Queues []*Queue
}

// Publish routes a message and returns the number of queues it was routed to.
func (v *VHost) Publish(exchangeName, routingKey string, msg *model.Message) (int, *Error) {
	r, err := v.PublishMessage(exchangeName, routingKey, msg)
	return r.Routed, err
}

// PublishMessage routes a message and reports both routed and rejected queues.
// It returns once every persisted copy is on disk, so the caller can
// acknowledge the message to its publisher.
func (v *VHost) PublishMessage(exchangeName, routingKey string, msg *model.Message) (PublishResult, *Error) {
	if !msg.Persistent() {
		return v.publish(exchangeName, routingKey, msg, nil, nil, false)
	}
	done := make(chan struct{})
	res, err := v.PublishAsync(exchangeName, routingKey, msg, func() { close(done) })
	if err != nil {
		return res, err
	}
	<-done
	return res, nil
}

// PublishAsync routes a message without waiting for the disk. durable, when
// not nil, is called once every persisted copy is on disk: right away when
// nothing had to be persisted, otherwise later from the store's goroutine. It
// must not block. durable is not called when an error is returned.
func (v *VHost) PublishAsync(exchangeName, routingKey string, msg *model.Message, durable func()) (PublishResult, *Error) {
	return v.PublishConfirmed(exchangeName, routingKey, msg, durable, nil)
}

// PublishConfirmed is PublishAsync for a publisher that confirms: rejected,
// when not nil, is called before durable if a queue of another node refused
// the message, which the result cannot tell yet.
func (v *VHost) PublishConfirmed(exchangeName, routingKey string, msg *model.Message, durable, rejected func()) (PublishResult, *Error) {
	if durable == nil {
		return v.publish(exchangeName, routingKey, msg, nil, nil, false)
	}
	d := newDurability(durable)
	d.rejected = rejected
	res, err := v.publish(exchangeName, routingKey, msg, d, nil, false)
	if err != nil {
		return res, err
	}
	d.release()
	return res, nil
}

// publishDeadLetter routes a dead-lettered message, dropping it for queues
// that would form a dead-letter cycle without a rejection.
func (v *VHost) publishDeadLetter(exchangeName, routingKey string, msg *model.Message, redelivered bool) {
	deaths, _ := msg.Properties.Headers["x-death"].([]any)
	_, _ = v.publish(exchangeName, routingKey, msg, nil, func(q *Queue) bool {
		return !deadLetterCycle(deaths, q.Name)
	}, redelivered)
}

func (v *VHost) publish(exchangeName, routingKey string, msg *model.Message, d *durability, accept func(*Queue) bool, redelivered bool) (PublishResult, *Error) {
	var res PublishResult
	var queues []*Queue
	var source *Exchange
	if accept == nil {
		if err := validateCCHeaders(msg); err != nil {
			return res, err
		}
	}
	if exchangeName == "" && strings.HasPrefix(routingKey, replyToPrefix) {
		// Direct reply-to: the reply goes straight to the consumer and is
		// neither queued nor persisted.
		if accept == nil {
			v.broker.stats.Published.Add(1)
		}
		if sink, ok := v.ReplyTo(routingKey); ok && sink.DeliverReply(msg) {
			res.Routed = 1
			v.broker.stats.Routed.Add(1)
		} else {
			v.broker.stats.Unroutable.Add(1)
		}
		return res, nil
	}
	if exchangeName == "" {
		for _, k := range routingKeys(routingKey, msg) {
			if q, ok := v.Queue(k); ok && !slices.Contains(queues, q) {
				queues = append(queues, q)
			}
		}
	} else {
		ex, ok := v.Exchange(exchangeName)
		if !ok {
			return res, errf(CodeNotFound, "no exchange '%s' in vhost '%s'", exchangeName, v.Name)
		}
		if ex.Internal {
			return res, errf(CodeAccessRefused, "cannot publish to internal exchange '%s' in vhost '%s'", exchangeName, v.Name)
		}
		source = ex
		seen := map[*Exchange]bool{}
		if delay, ok := delayOf(ex, msg); ok {
			// The message waits in the vhost: this publish routes nowhere.
			if err := v.delayed.hold(ex, routingKey, msg, delay, d); err != nil {
				return res, err
			}
		} else {
			queues = v.route(ex, routingKey, msg)
		}
		// Follow the alternate-exchange chain while the message is unroutable.
		for cur := ex; len(queues) == 0 && cur != nil; {
			seen[cur] = true
			ae := cur.alternateExchange()
			if ae == "" {
				break
			}
			next, ok := v.Exchange(ae)
			if !ok || seen[next] {
				break
			}
			queues = v.route(next, routingKey, msg)
			cur = next
		}
	}
	if accept == nil {
		// Client publishes only: dead-lettered messages are not counted.
		v.broker.stats.Published.Add(1)
		if len(queues) == 0 {
			v.broker.stats.Unroutable.Add(1)
		} else {
			v.broker.stats.Routed.Add(1)
		}
		if source != nil {
			source.publishIn.Add(1)
			source.publishOut.Add(uint64(len(queues)))
		}
	}
	res.Queues = queues
	if len(queues) > 0 {
		msg = withoutBCC(msg)
	}
	for _, q := range queues {
		if accept != nil && !accept(q) {
			continue
		}
		res.Routed++
		ok, err := q.offer(model.Entry{ID: v.broker.NextID(), Message: msg, Redelivered: redelivered}, d)
		if err != nil {
			return res, err
		}
		if !ok {
			if res.Rejected == 0 {
				res.RejectedQueue = q.Name
			}
			res.Rejected++
		}
	}
	return res, nil
}

// Route returns the queues a message published to an exchange with a
// routing key would reach (the stream protocol's route command).
func (v *VHost) Route(exchange, routingKey string) ([]*Queue, *Error) {
	ex, ok := v.Exchange(exchange)
	if !ok {
		return nil, errf(CodeNotFound, "no exchange '%s' in vhost '%s'", exchange, v.Name)
	}
	return v.route(ex, routingKey, nil), nil
}

func (v *VHost) route(ex *Exchange, routingKey string, msg *model.Message) []*Queue {
	r := router{keys: routingKeys(routingKey, msg), msg: msg}
	if msg != nil {
		r.headers = msg.Properties.Headers
	}
	r.visit(ex, 0)
	return r.queues
}

// withoutBCC returns msg without its BCC header, which RabbitMQ removes
// before delivery so that recipients do not see it.
func withoutBCC(msg *model.Message) *model.Message {
	if _, ok := msg.Properties.Headers["BCC"]; !ok {
		return msg
	}
	out := *msg
	out.Properties.Headers = maps.Clone(msg.Properties.Headers)
	delete(out.Properties.Headers, "BCC")
	return &out
}

// validateCCHeaders rejects CC and BCC headers that are not arrays, as
// RabbitMQ does when it parses the message.
func validateCCHeaders(msg *model.Message) *Error {
	for _, h := range []string{"CC", "BCC"} {
		if v, ok := msg.Properties.Headers[h]; ok {
			if _, isArray := v.([]any); !isArray {
				return errf(CodePreconditionFail, "invalid message: {unacceptable_type_in_header,%q,%s}", h, fieldType(v))
			}
		}
	}
	return nil
}

// routingKeys returns the routing key followed by those of the CC and BCC
// headers (sender-selected distribution), as RabbitMQ routes them.
func routingKeys(routingKey string, msg *model.Message) []string {
	keys := []string{routingKey}
	if msg == nil {
		return keys
	}
	for _, h := range []string{"CC", "BCC"} {
		list, _ := msg.Properties.Headers[h].([]any)
		for _, k := range list {
			if s, ok := stringValue(k); ok {
				keys = append(keys, s)
			}
		}
	}
	return keys
}

// router collects the queues a message reaches, following exchange-to-exchange
// bindings. Most publishes reach a few queues through one exchange, so
// destinations are deduplicated by a linear scan until there are many.
type router struct {
	keys      []string
	headers   model.Table
	msg       *model.Message
	queues    []*Queue
	queueSet  map[*Queue]struct{}
	exchanges []*Exchange
}

func (r *router) visit(ex *Exchange, depth int) {
	if depth > 32 {
		return
	}
	for _, x := range r.exchanges {
		if x == ex {
			return
		}
	}
	r.exchanges = append(r.exchanges, ex)
	for _, b := range ex.match(r) {
		if b.Queue != nil {
			r.addQueue(b.Queue)
		} else if b.Exchange != nil {
			r.visit(b.Exchange, depth+1)
		}
	}
}

func (r *router) addQueue(q *Queue) {
	if r.queueSet != nil {
		if _, ok := r.queueSet[q]; ok {
			return
		}
		r.queueSet[q] = struct{}{}
		r.queues = append(r.queues, q)
		return
	}
	for _, x := range r.queues {
		if x == q {
			return
		}
	}
	r.queues = append(r.queues, q)
	if len(r.queues) > 16 {
		r.queueSet = make(map[*Queue]struct{}, 2*len(r.queues))
		for _, x := range r.queues {
			r.queueSet[x] = struct{}{}
		}
	}
}

// Queues returns a snapshot of all queues.
func (v *VHost) Queues() []*Queue {
	v.mu.RLock()
	defer v.mu.RUnlock()
	out := make([]*Queue, 0, len(v.queues))
	for _, q := range v.queues {
		out = append(out, q)
	}
	return out
}

// Exchanges returns a snapshot of all exchanges.
func (v *VHost) Exchanges() []*Exchange {
	v.mu.RLock()
	defer v.mu.RUnlock()
	out := make([]*Exchange, 0, len(v.exchanges))
	for _, e := range v.exchanges {
		out = append(out, e)
	}
	return out
}

// Close stops every queue in the vhost.
func (v *VHost) Close() {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return
	}
	v.closed = true
	v.delayed.close(false)
	v.retained.close(false)
	queues := make([]*Queue, 0, len(v.queues))
	for _, q := range v.queues {
		queues = append(queues, q)
	}
	v.mu.Unlock()
	for _, q := range queues {
		_ = q.Close()
	}
}
