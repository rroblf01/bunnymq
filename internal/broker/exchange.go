package broker

import (
	"encoding/json"
	"reflect"
	"strings"
	"sync"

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

	mu       sync.RWMutex
	bindings []*Binding
	vhost    *VHost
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
	return &Exchange{
		Name: name, Type: typ, Durable: durable, AutoDelete: autoDelete,
		Internal: internal, Args: args, vhost: v,
	}
}

func (e *Exchange) BindQueue(q *Queue, routingKey string, args model.Table) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, b := range e.bindings {
		if b.Queue == q && b.Exchange == nil && b.RoutingKey == routingKey && argsEqual(b.Args, args) {
			return
		}
	}
	e.bindings = append(e.bindings, &Binding{Queue: q, RoutingKey: routingKey, Args: args})
}

func (e *Exchange) UnbindQueue(q *Queue, routingKey string, args model.Table) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i, b := range e.bindings {
		if b.Queue == q && b.Exchange == nil && b.RoutingKey == routingKey {
			e.bindings = append(e.bindings[:i], e.bindings[i+1:]...)
			return true
		}
	}
	return false
}

func (e *Exchange) BindExchange(dst *Exchange, routingKey string, args model.Table) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, b := range e.bindings {
		if b.Queue == nil && b.Exchange == dst && b.RoutingKey == routingKey && argsEqual(b.Args, args) {
			return
		}
	}
	e.bindings = append(e.bindings, &Binding{Exchange: dst, RoutingKey: routingKey, Args: args})
}

func (e *Exchange) UnbindExchange(dst *Exchange, routingKey string, args model.Table) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i, b := range e.bindings {
		if b.Queue == nil && b.Exchange == dst && b.RoutingKey == routingKey {
			e.bindings = append(e.bindings[:i], e.bindings[i+1:]...)
			return true
		}
	}
	return false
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

func (e *Exchange) removeDestination(q *Queue, dst *Exchange) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	changed := false
	out := e.bindings[:0]
	for _, b := range e.bindings {
		if (q != nil && b.Queue == q) || (dst != nil && b.Exchange == dst) {
			changed = true
			continue
		}
		out = append(out, b)
	}
	e.bindings = out
	return changed
}

func (e *Exchange) match(routingKey string, headers model.Table) []*Binding {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var out []*Binding
	for _, b := range e.bindings {
		var ok bool
		switch e.Type {
		case "fanout":
			ok = true
		case "direct":
			ok = b.RoutingKey == routingKey
		case "topic":
			ok = topicMatch(b.RoutingKey, routingKey)
		case "headers":
			ok = headersMatch(b.Args, headers)
		}
		if ok {
			out = append(out, b)
		}
	}
	return out
}

func topicMatch(pattern, key string) bool {
	p := strings.Split(pattern, ".")
	k := strings.Split(key, ".")
	dp := make([][]bool, len(p)+1)
	for i := range dp {
		dp[i] = make([]bool, len(k)+1)
	}
	dp[0][0] = true
	for i := 1; i <= len(p); i++ {
		if p[i-1] == "#" {
			dp[i][0] = dp[i-1][0]
		}
	}
	for i := 1; i <= len(p); i++ {
		for j := 1; j <= len(k); j++ {
			switch p[i-1] {
			case "#":
				dp[i][j] = dp[i-1][j] || dp[i][j-1]
			case "*":
				dp[i][j] = dp[i-1][j-1]
			default:
				dp[i][j] = dp[i-1][j-1] && p[i-1] == k[j-1]
			}
		}
	}
	return dp[len(p)][len(k)]
}

func headersMatch(bindingArgs, headers model.Table) bool {
	matchAny := false
	var conditions int
	for k, v := range bindingArgs {
		if k == "x-match" {
			if s, ok := v.(string); ok && strings.EqualFold(s, "any") {
				matchAny = true
			}
			continue
		}
		conditions++
		hv, ok := headers[k]
		if !ok || !reflect.DeepEqual(hv, v) {
			if matchAny {
				continue
			}
			return false
		}
		if matchAny {
			return true
		}
	}
	if matchAny {
		return false
	}
	return true
}

func argsEqual(a, b model.Table) bool {
	if len(a) != len(b) {
		return false
	}
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	if err1 != nil || err2 != nil {
		return reflect.DeepEqual(a, b)
	}
	return string(ab) == string(bb)
}
