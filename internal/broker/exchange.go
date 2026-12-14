package broker

import (
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Exchange routes messages to queues and other exchanges.
type Exchange struct {
	Name       string
	Type       string
	Durable    bool
	AutoDelete bool
	Internal   bool
	Args       model.Table

	// kind is the type that routes messages: Type, or the x-delayed-type of
	// a delayed message exchange.
	kind string

	// publishIn and publishOut count client publishes into the exchange and
	// the copies it routed to queues, for the management API.
	publishIn, publishOut atomic.Uint64

	mu       sync.RWMutex
	bindings []*Binding // in creation order, for listings and fanout/headers routing
	byKey    map[bindingKey][]*Binding
	direct   map[string][]*Binding      // direct exchanges: bindings by routing key
	topic    *topicNode                 // topic exchanges: trie of binding patterns
	ring     []ringEntry                // consistent hash exchanges: destinations and weights
	ringSize int                        // their total weight, the number of buckets
	sorted   atomic.Pointer[[]*Binding] // modulus hash exchanges: bindings sorted by destination, built on demand
	vhost    *VHost
	// policyArgs holds arguments contributed by the matching policy. They are
	// kept apart from Args so redeclaration equivalence uses declared values.
	policyArgs model.Table
	policyName string
}

// alternateExchange returns the effective alternate exchange: the declared
// argument wins over a policy, as in RabbitMQ.
func (e *Exchange) alternateExchange() string {
	if ae, ok := e.Args["alternate-exchange"].(string); ok {
		return ae
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	ae, _ := e.policyArgs["alternate-exchange"].(string)
	return ae
}

// Binding connects an exchange to a queue or another exchange.
type Binding struct {
	Queue      *Queue
	Exchange   *Exchange
	RoutingKey string
	Args       model.Table
}

func newExchange(v *VHost, name, typ string, durable, autoDelete, internal bool, args model.Table) *Exchange {
	if args == nil {
		args = model.Table{}
	}
	kind := typ
	if typ == DelayedExchangeType {
		// Exchanges recovered or redeclared without a valid x-delayed-type
		// route like a direct exchange.
		kind = "direct"
		if t, ok := stringValue(args["x-delayed-type"]); ok && routingType(t) {
			kind = t
		}
	}
	return &Exchange{
		Name: name, Type: typ, kind: kind, Durable: durable, AutoDelete: autoDelete,
		Internal: internal, Args: args, vhost: v,
	}
}

// BindQueue binds a queue and reports whether the binding is new.
func (e *Exchange) BindQueue(q *Queue, routingKey string, args model.Table) bool {
	return e.bind(&Binding{Queue: q, RoutingKey: routingKey, Args: args})
}

func (e *Exchange) UnbindQueue(q *Queue, routingKey string, args model.Table) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.unbind(bindingKey{queue: q, key: routingKey}, args)
}

// BindExchange binds an exchange and reports whether the binding is new.
func (e *Exchange) BindExchange(dst *Exchange, routingKey string, args model.Table) bool {
	return e.bind(&Binding{Exchange: dst, RoutingKey: routingKey, Args: args})
}

func (e *Exchange) UnbindExchange(dst *Exchange, routingKey string, args model.Table) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.unbind(bindingKey{exchange: dst, key: routingKey}, args)
}

// bind adds b unless an identical binding exists, and reports whether it
// did.
func (e *Exchange) bind(b *Binding) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.find(keyOf(b), b.Args) != nil {
		return false
	}
	e.bindings = append(e.bindings, b)
	e.index(b)
	return true
}

// BindingInfo is a management-facing view of a binding.
type BindingInfo struct {
	DestinationType string
	Destination     string
	RoutingKey      string
	Args            model.Table
}

// Bindings returns a snapshot of the exchange bindings.
func (e *Exchange) Bindings() []BindingInfo {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]BindingInfo, 0, len(e.bindings))
	for _, b := range e.bindings {
		info := BindingInfo{RoutingKey: b.RoutingKey, Args: b.Args}
		if b.Queue != nil {
			info.DestinationType = "queue"
			info.Destination = b.Queue.Name
		} else if b.Exchange != nil {
			info.DestinationType = "exchange"
			info.Destination = b.Exchange.Name
		}
		out = append(out, info)
	}
	return out
}

func (e *Exchange) bindingsSnapshot() []*Binding {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]*Binding, len(e.bindings))
	copy(out, e.bindings)
	return out
}

func (e *Exchange) hasBindings() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.bindings) > 0
}

func (e *Exchange) removeDestination(q *Queue, dst *Exchange) []*Binding {
	e.mu.Lock()
	defer e.mu.Unlock()
	var removed []*Binding
	out := e.bindings[:0]
	for _, b := range e.bindings {
		if (q != nil && b.Queue == q) || (dst != nil && b.Exchange == dst) {
			removed = append(removed, b)
			e.unindex(b)
			continue
		}
		out = append(out, b)
	}
	clear(e.bindings[len(out):])
	e.bindings = out
	return removed
}

func (e *Exchange) match(r *router) []*Binding {
	e.mu.RLock()
	defer e.mu.RUnlock()
	switch e.kind {
	case "direct":
		if len(r.keys) == 1 {
			return append([]*Binding(nil), e.direct[r.keys[0]]...)
		}
		var out []*Binding
		for _, k := range r.keys {
			out = append(out, e.direct[k]...)
		}
		return out
	case "topic":
		if e.topic == nil {
			return nil
		}
		var out []*Binding
		for _, k := range r.keys {
			out = e.topic.match(topicWords(k), 0, out)
		}
		return out
	case "fanout":
		return append([]*Binding(nil), e.bindings...)
	case FederationUpstreamType:
		if !e.federationForwards(r.headers) {
			return nil
		}
		return append([]*Binding(nil), e.bindings...)
	case ConsistentHashType, ModulusHashType, LocalRandomType:
		return e.matchOne(r)
	}
	var out []*Binding
	for _, b := range e.bindings {
		if headersMatch(b.Args, r.headers) {
			out = append(out, b)
		}
	}
	return out
}

// topicMatch reports whether a binding pattern matches a routing key.
func topicMatch(pattern, key string) bool {
	n := &topicNode{}
	b := &Binding{RoutingKey: pattern}
	n.insert(b)
	return len(n.match(topicWords(key), 0, nil)) > 0
}

// headersMatch implements the headers exchange. x-match may be all (the
// default), any, all-with-x or any-with-x. Binding keys starting with "x-" are
// ignored unless a -with-x mode is used. A void (nil) binding value matches
// on the presence of the header alone.
func headersMatch(bindingArgs, headers model.Table) bool {
	mode, _ := bindingArgs["x-match"].(string)
	mode = strings.ToLower(mode)
	matchAny := mode == "any" || mode == "any-with-x"
	withX := strings.HasSuffix(mode, "-with-x")
	conditions := 0
	for k, want := range bindingArgs {
		if k == "x-match" || (!withX && strings.HasPrefix(k, "x-")) {
			continue
		}
		conditions++
		got, present := headers[k]
		ok := present && (want == nil || fieldEqual(want, got))
		if matchAny && ok {
			return true
		}
		if !matchAny && !ok {
			return false
		}
	}
	if matchAny {
		return false
	}
	return true
}

// fieldEqual compares field-table values by value, so integers of different
// widths and string/byte representations compare equal, as in RabbitMQ.
func fieldEqual(a, b any) bool {
	if ai, ok := intValue(a); ok {
		if bi, ok := intValue(b); ok {
			return ai == bi
		}
	}
	if af, ok := floatValue(a); ok {
		if bf, ok := floatValue(b); ok {
			return af == bf
		}
	}
	if as, ok := stringValue(a); ok {
		if bs, ok := stringValue(b); ok {
			return as == bs
		}
	}
	return reflect.DeepEqual(a, b)
}

func intValue(v any) (int64, bool) {
	switch x := v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return intArg(x), true
	}
	return 0, false
}

func floatValue(v any) (float64, bool) {
	switch x := v.(type) {
	case float32:
		return float64(x), true
	case float64:
		return x, true
	}
	if i, ok := intValue(v); ok {
		return float64(i), true
	}
	return 0, false
}

func stringValue(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	}
	return "", false
}

func argsEqual(a, b model.Table) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		// A nil table and an empty table are the same declaration.
		return true
	}
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	if err1 != nil || err2 != nil {
		return reflect.DeepEqual(a, b)
	}
	return string(ab) == string(bb)
}

// Policy returns the name of the policy applied to the exchange, if any.
func (e *Exchange) Policy() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.policyName
}

// TopicMatches reports whether a topic exchange binding key matches a
// routing key, as routing does.
func TopicMatches(pattern, key string) bool {
	return topicMatch(pattern, key)
}

// PublishStats returns the messages published into the exchange and the
// copies it routed to queues.
func (e *Exchange) PublishStats() (in, out uint64) {
	return e.publishIn.Load(), e.publishOut.Load()
}
