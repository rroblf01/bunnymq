package broker

import (
	"strings"
	"sync"

	"github.com/rroblf01/bunnymq/internal/model"
)

// VHost isolates exchanges and queues, mirroring an AMQP virtual host.
type VHost struct {
	Name   string
	broker *Broker

	mu        sync.RWMutex
	exchanges map[string]*Exchange
	queues    map[string]*Queue
	policies  map[string]*Policy
	closed    bool
}

func newVHost(b *Broker, name string) *VHost {
	v := &VHost{
		Name:      name,
		broker:    b,
		exchanges: make(map[string]*Exchange),
		queues:    make(map[string]*Queue),
		policies:  make(map[string]*Policy),
	}
	v.ensureBuiltins()
	return v
}

func (v *VHost) ensureBuiltins() {
	builtins := []struct {
		name string
		typ  string
	}{
		{"", "direct"},
		{"amq.direct", "direct"},
		{"amq.fanout", "fanout"},
		{"amq.topic", "topic"},
		{"amq.headers", "headers"},
		{"amq.match", "headers"},
	}
	for _, b := range builtins {
		if _, ok := v.exchanges[b.name]; !ok {
			v.exchanges[b.name] = newExchange(v, b.name, b.typ, true, false, false, model.Table{})
		}
	}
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

// DeclareExchange creates an exchange or validates an existing declaration.
func (v *VHost) DeclareExchange(name, typ string, passive, durable, autoDelete, internal bool, args model.Table) (*Exchange, *Error) {
	if name == "" {
		return nil, errf(CodeAccessRefused, "the default exchange cannot be declared")
	}
	if typ == "" {
		typ = "direct"
	}
	switch typ {
	case "direct", "fanout", "topic", "headers":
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
		if existing.Type != typ || existing.Durable != durable || existing.AutoDelete != autoDelete || existing.Internal != internal {
			return nil, errf(CodePreconditionFail, "exchange %q already exists with different properties", name)
		}
		return existing, nil
	}
	v.mu.RLock()
	existing, ok := v.exchanges[name]
	v.mu.RUnlock()
	if ok {
		if existing.Type != typ || existing.Durable != durable || existing.AutoDelete != autoDelete || existing.Internal != internal || !argsEqual(existing.Args, args) {
			return nil, errf(CodePreconditionFail, "exchange %q already exists with different properties", name)
		}
		v.applyExchangePolicy(existing)
		return existing, nil
	}
	if passive {
		return nil, errf(CodeNotFound, "exchange %q not found", name)
	}
	e := newExchange(v, name, typ, durable, autoDelete, internal, args)
	v.applyExchangePolicy(e)
	v.mu.Lock()
	v.exchanges[name] = e
	v.mu.Unlock()
	v.broker.save()
	return e, nil
}

// DeleteExchange removes an exchange.
func (v *VHost) DeleteExchange(name string, ifUnused bool) *Error {
	v.mu.Lock()
	e, ok := v.exchanges[name]
	if !ok {
		v.mu.Unlock()
		return errf(CodeNotFound, "exchange %q not found", name)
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
		other.removeDestination(nil, e)
	}
	v.broker.save()
	return nil
}

// DeclareQueue creates a queue or validates an existing declaration.
func (v *VHost) DeclareQueue(name string, passive, durable, exclusive, autoDelete bool, args model.Table, owner string) (*Queue, *Error) {
	generated := false
	if name == "" {
		name = randomQueueName()
		exclusive = true
		autoDelete = true
		generated = true
	}
	if strings.HasPrefix(name, "amq.") && !generated {
		if _, ok := v.Queue(name); !ok {
			return nil, errf(CodeAccessRefused, "queue name %q is reserved", name)
		}
	}
	v.mu.RLock()
	existing, ok := v.queues[name]
	v.mu.RUnlock()
	if ok {
		if existing.Exclusive && existing.Owner != owner {
			return nil, errf(CodeResourceLocked, "queue %q is exclusive to another connection", name)
		}
		if existing.Durable != durable || existing.Exclusive != exclusive || existing.AutoDelete != autoDelete || !argsEqual(existing.Args, args) {
			return nil, errf(CodePreconditionFail, "queue %q already exists with different properties", name)
		}
		v.applyQueuePolicy(existing)
		return existing, nil
	}
	if passive {
		return nil, errf(CodeNotFound, "queue %q not found", name)
	}
	if strArg(args["x-queue-type"]) == "stream" {
		return nil, errf(CodeNotImplemented, "stream queues are not supported")
	}
	if p := intArg(args["x-max-priority"]); p < 0 || p > 255 {
		return nil, errf(CodePreconditionFail, "x-max-priority must be between 0 and 255")
	}
	q, err := newQueue(v, name, durable, exclusive, autoDelete, args, owner)
	if err != nil {
		return nil, err
	}
	v.applyQueuePolicy(q)
	v.mu.Lock()
	v.queues[name] = q
	v.mu.Unlock()
	v.broker.save()
	return q, nil
}

// DeleteQueue removes a queue and all of its bindings.
func (v *VHost) DeleteQueue(name string, ifUnused, ifEmpty bool) *Error {
	return v.deleteQueue(name, ifUnused, ifEmpty)
}

func (v *VHost) deleteQueue(name string, ifUnused, ifEmpty bool) *Error {
	v.mu.Lock()
	q, ok := v.queues[name]
	if !ok {
		v.mu.Unlock()
		return errf(CodeNotFound, "queue %q not found", name)
	}
	if ifUnused && q.HasConsumers() {
		v.mu.Unlock()
		return errf(CodePreconditionFail, "queue %q is in use", name)
	}
	if ifEmpty {
		ready, unacked := q.Depth()
		if ready > 0 || unacked > 0 {
			v.mu.Unlock()
			return errf(CodePreconditionFail, "queue %q is not empty", name)
		}
	}
	delete(v.queues, name)
	v.mu.Unlock()

	q.Close()
	v.mu.RLock()
	exchanges := make([]*Exchange, 0, len(v.exchanges))
	for _, e := range v.exchanges {
		exchanges = append(exchanges, e)
	}
	v.mu.RUnlock()
	for _, e := range exchanges {
		e.removeDestination(q, nil)
	}
	if q.Durable {
		_ = v.broker.store.DeleteQueue(v.Name, name)
	}
	v.broker.save()
	return nil
}

// DeleteExclusive removes all exclusive queues owned by a connection.
func (v *VHost) DeleteExclusive(owner string) {
	if owner == "" {
		return
	}
	v.mu.RLock()
	var names []string
	for name, q := range v.queues {
		q.mu.Lock()
		exclusive := q.Exclusive && q.Owner == owner
		q.mu.Unlock()
		if exclusive {
			names = append(names, name)
		}
	}
	v.mu.RUnlock()
	for _, name := range names {
		_ = v.deleteQueue(name, false, false)
	}
}

// PurgeQueue removes ready messages from a queue.
func (v *VHost) PurgeQueue(name string) (int, *Error) {
	q, ok := v.Queue(name)
	if !ok {
		return 0, errf(CodeNotFound, "queue %q not found", name)
	}
	return q.Purge(), nil
}

// BindQueue creates a queue binding.
func (v *VHost) BindQueue(queueName, exchangeName, routingKey string, args model.Table) *Error {
	q, ok := v.Queue(queueName)
	if !ok {
		return errf(CodeNotFound, "queue %q not found", queueName)
	}
	ex, ok := v.Exchange(exchangeName)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", exchangeName)
	}
	ex.BindQueue(q, routingKey, args)
	v.broker.save()
	return nil
}

// UnbindQueue removes a queue binding.
func (v *VHost) UnbindQueue(queueName, exchangeName, routingKey string, args model.Table) *Error {
	q, ok := v.Queue(queueName)
	if !ok {
		return errf(CodeNotFound, "queue %q not found", queueName)
	}
	ex, ok := v.Exchange(exchangeName)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", exchangeName)
	}
	if !ex.UnbindQueue(q, routingKey, args) {
		return errf(CodeNotFound, "binding not found")
	}
	v.broker.save()
	if ex.AutoDelete && !ex.hasBindings() {
		v.deleteExchangeIfAuto(ex)
	}
	return nil
}

// BindExchange creates an exchange-to-exchange binding.
func (v *VHost) BindExchange(destination, source, routingKey string, args model.Table) *Error {
	dst, ok := v.Exchange(destination)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", destination)
	}
	src, ok := v.Exchange(source)
	if !ok {
		return errf(CodeNotFound, "exchange %q not found", source)
	}
	src.BindExchange(dst, routingKey, args)
	v.broker.save()
	return nil
}

// UnbindExchange removes an exchange-to-exchange binding.
func (v *VHost) UnbindExchange(destination, source, routingKey string, args model.Table) *Error {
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
	v.broker.save()
	if src.AutoDelete && !src.hasBindings() {
		v.deleteExchangeIfAuto(src)
	}
	return nil
}

func (v *VHost) deleteExchangeIfAuto(e *Exchange) {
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
		other.removeDestination(nil, e)
	}
	v.broker.save()
}

// Publish routes a message and returns the number of queues that accepted it.
func (v *VHost) Publish(exchangeName, routingKey string, msg *model.Message) (int, *Error) {
	if exchangeName == "" {
		q, ok := v.Queue(routingKey)
		if !ok {
			return 0, nil
		}
		e := model.Entry{ID: v.broker.NextID(), Message: msg}
		if err := q.Enqueue(e); err != nil {
			return 0, err
		}
		return 1, nil
	}
	ex, ok := v.Exchange(exchangeName)
	if !ok {
		return 0, errf(CodeNotFound, "exchange %q not found", exchangeName)
	}
	if ex.Internal {
		return 0, errf(CodeAccessRefused, "exchange %q is internal", exchangeName)
	}
	queues := v.route(ex, routingKey, msg.Properties.Headers, nil, 0)
	if len(queues) == 0 {
		if ae := strArg(ex.Args["alternate-exchange"]); ae != "" {
			if alt, ok := v.Exchange(ae); ok {
				queues = v.route(alt, routingKey, msg.Properties.Headers, map[*Exchange]bool{ex: true}, 1)
			}
		}
	}
	n := 0
	for _, q := range queues {
		e := model.Entry{ID: v.broker.NextID(), Message: msg}
		if err := q.Enqueue(e); err != nil {
			return n, err
		}
		n++
	}
	v.broker.stats.Published.Add(1)
	return n, nil
}

func (v *VHost) route(ex *Exchange, routingKey string, headers model.Table, seen map[*Exchange]bool, depth int) []*Queue {
	if seen == nil {
		seen = make(map[*Exchange]bool)
	}
	if seen[ex] || depth > 32 {
		return nil
	}
	seen[ex] = true
	var out []*Queue
	dedup := make(map[*Queue]bool)
	for _, b := range ex.match(routingKey, headers) {
		if b.Queue != nil {
			if !dedup[b.Queue] {
				dedup[b.Queue] = true
				out = append(out, b.Queue)
			}
			continue
		}
		if b.Exchange != nil {
			for _, q := range v.route(b.Exchange, routingKey, headers, seen, depth+1) {
				if !dedup[q] {
					dedup[q] = true
					out = append(out, q)
				}
			}
		}
	}
	return out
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
	queues := make([]*Queue, 0, len(v.queues))
	for _, q := range v.queues {
		queues = append(queues, q)
	}
	v.mu.Unlock()
	for _, q := range queues {
		_ = q.Close()
	}
}
