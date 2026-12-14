package broker

import (
	"strings"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Routing indexes keep a publish from scanning every binding of an exchange:
// direct exchanges look the routing key up in a map and topic exchanges walk
// a trie of words, as RabbitMQ does. Fanout and headers exchanges consider
// every binding anyway.

// bindingKey identifies the bindings between an exchange and one destination
// with one routing key; their arguments tell them apart.
type bindingKey struct {
	queue    *Queue
	exchange *Exchange
	key      string
}

func keyOf(b *Binding) bindingKey {
	return bindingKey{queue: b.Queue, exchange: b.Exchange, key: b.RoutingKey}
}

// topicWords splits a routing key or binding pattern into words. Like
// RabbitMQ, the empty string has no words, so "*" does not match it.
func topicWords(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ".")
}

// topicNode is a node of the topic trie: children by word, "*" and "#"
// children, and the bindings whose pattern ends here.
type topicNode struct {
	words    map[string]*topicNode
	star     *topicNode
	hash     *topicNode
	bindings []*Binding
}

func (n *topicNode) empty() bool {
	return len(n.words) == 0 && n.star == nil && n.hash == nil && len(n.bindings) == 0
}

func (n *topicNode) child(word string, create bool) *topicNode {
	switch word {
	case "*":
		if n.star == nil && create {
			n.star = &topicNode{}
		}
		return n.star
	case "#":
		if n.hash == nil && create {
			n.hash = &topicNode{}
		}
		return n.hash
	}
	c := n.words[word]
	if c == nil && create {
		if n.words == nil {
			n.words = make(map[string]*topicNode)
		}
		c = &topicNode{}
		n.words[word] = c
	}
	return c
}

func (n *topicNode) insert(b *Binding) {
	node := n
	for _, w := range topicWords(b.RoutingKey) {
		node = node.child(w, true)
	}
	node.bindings = append(node.bindings, b)
}

// remove deletes b and prunes the nodes it leaves empty, so subscription
// churn (MQTT clients come and go) does not grow the trie.
func (n *topicNode) remove(b *Binding) {
	n.removeWords(topicWords(b.RoutingKey), b)
}

func (n *topicNode) removeWords(words []string, b *Binding) {
	if len(words) == 0 {
		for i, x := range n.bindings {
			if x == b {
				n.bindings = append(n.bindings[:i], n.bindings[i+1:]...)
				break
			}
		}
		return
	}
	c := n.child(words[0], false)
	if c == nil {
		return
	}
	c.removeWords(words[1:], b)
	if !c.empty() {
		return
	}
	switch words[0] {
	case "*":
		n.star = nil
	case "#":
		n.hash = nil
	default:
		delete(n.words, words[0])
	}
}

// match appends the bindings whose pattern matches words[i:]. A binding can
// be reached more than once through "#"; callers deduplicate destinations.
func (n *topicNode) match(words []string, i int, out []*Binding) []*Binding {
	if i == len(words) {
		out = append(out, n.bindings...)
	} else {
		if c := n.words[words[i]]; c != nil {
			out = c.match(words, i+1, out)
		}
		if n.star != nil {
			out = n.star.match(words, i+1, out)
		}
	}
	if n.hash != nil {
		// "#" matches zero or more words.
		for j := i; j <= len(words); j++ {
			out = n.hash.match(words, j, out)
		}
	}
	return out
}

// index adds b to the exchange's indexes. The caller holds e.mu.
func (e *Exchange) index(b *Binding) {
	if e.byKey == nil {
		e.byKey = make(map[bindingKey][]*Binding)
	}
	k := keyOf(b)
	e.byKey[k] = append(e.byKey[k], b)
	switch e.kind {
	case "direct":
		if e.direct == nil {
			e.direct = make(map[string][]*Binding)
		}
		e.direct[b.RoutingKey] = append(e.direct[b.RoutingKey], b)
	case "topic":
		if e.topic == nil {
			e.topic = &topicNode{}
		}
		e.topic.insert(b)
	case ConsistentHashType:
		e.ringAdd(b)
	}
	e.sorted.Store(nil)
}

// unindex removes b from the exchange's indexes. The caller holds e.mu.
func (e *Exchange) unindex(b *Binding) {
	k := keyOf(b)
	e.byKey[k] = without(e.byKey[k], b)
	if len(e.byKey[k]) == 0 {
		delete(e.byKey, k)
	}
	switch e.kind {
	case "direct":
		e.direct[b.RoutingKey] = without(e.direct[b.RoutingKey], b)
		if len(e.direct[b.RoutingKey]) == 0 {
			delete(e.direct, b.RoutingKey)
		}
	case "topic":
		if e.topic != nil {
			e.topic.remove(b)
		}
	case ConsistentHashType:
		e.ringRemove(b)
	}
	e.sorted.Store(nil)
}

// without removes b from list in place: index slices are owned by the
// exchange and only read under its lock.
func without(list []*Binding, b *Binding) []*Binding {
	for i, x := range list {
		if x == b {
			return append(list[:i], list[i+1:]...)
		}
	}
	return list
}

// find returns the binding to a destination with this key and arguments.
// The caller holds e.mu.
func (e *Exchange) find(k bindingKey, args model.Table) *Binding {
	for _, b := range e.byKey[k] {
		if argsEqual(b.Args, args) {
			return b
		}
	}
	return nil
}

// unbind removes the binding with this key and arguments. The caller holds
// e.mu.
func (e *Exchange) unbind(k bindingKey, args model.Table) bool {
	b := e.find(k, args)
	if b == nil {
		return false
	}
	e.unindex(b)
	for i, x := range e.bindings {
		if x == b {
			e.bindings = append(e.bindings[:i], e.bindings[i+1:]...)
			break
		}
	}
	return true
}
