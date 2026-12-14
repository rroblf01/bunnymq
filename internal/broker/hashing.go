package broker

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Exchange types that pick one destination per message, as in RabbitMQ 4.3:
// x-local-random and x-modulus-hash are built in, x-consistent-hash comes
// with the rabbitmq_consistent_hash_exchange plugin. The hashing types use
// Erlang's phash2 and rand (erlhash.go), so a message reaches the same queue
// as on RabbitMQ.
const (
	ConsistentHashType = "x-consistent-hash"
	ModulusHashType    = "x-modulus-hash"
	LocalRandomType    = "x-local-random"

	maxBindingWeight = 10_000
)

var hashProperties = []string{"correlation_id", "message_id", "timestamp"}

// validateHashArgs checks a new consistent hash exchange's arguments with
// the plugin's errors. A value that is not a string crashes the plugin's
// validation in RabbitMQ, which closes the connection with INTERNAL_ERROR.
func validateHashArgs(args model.Table) *Error {
	header, hasHeader := args["hash-header"]
	property, hasProperty := args["hash-property"]
	for _, present := range []struct {
		ok bool
		v  any
	}{{hasHeader, header}, {hasProperty, property}} {
		if _, isString := stringValue(present.v); present.ok && !isString {
			return errf(CodeInternalError, "")
		}
	}
	switch {
	case hasHeader && hasProperty:
		return errf(CodePreconditionFail, "hash-header and hash-property are mutually exclusive")
	case hasProperty:
		p, _ := stringValue(property)
		if !slices.Contains(hashProperties, p) {
			return errf(CodePreconditionFail, "Unsupported property: %s", p)
		}
	}
	return nil
}

// validateBinding checks a new binding against the exchange type's rules,
// with RabbitMQ's errors.
func (e *Exchange) validateBinding(q *Queue, key string) *Error {
	switch e.kind {
	case ConsistentHashType:
		if !isErlangInteger(key) {
			return errf(CodePreconditionFail, "The binding key must be an integer: %s", erlangBinary(key))
		}
		if w := bindingWeight(key); w < 1 {
			return errf(CodePreconditionFail, "The binding key must be greater than 0")
		} else if w > maxBindingWeight {
			return errf(CodePreconditionFail, "The binding key must not exceed %d", maxBindingWeight)
		}
	case LocalRandomType:
		if key != "" {
			return errf(CodePreconditionFail, "Non empty binding '%s' key not permitted", key)
		}
		if q == nil {
			return errf(CodePreconditionFail, "Destination not found")
		}
		switch q.Opts.QueueType {
		case "quorum":
			return errf(CodePreconditionFail, "Queue type rabbit_quorum_queue not valid for this exchange type")
		case "stream":
			return errf(CodePreconditionFail, "Queue type rabbit_stream_queue not valid for this exchange type")
		}
	}
	return nil
}

// isErlangInteger reports whether list_to_integer accepts s: an optional
// sign and digits.
func isErlangInteger(s string) bool {
	if len(s) > 0 && (s[0] == '+' || s[0] == '-') {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// bindingWeight parses a weight that isErlangInteger accepted, saturating
// large values.
func bindingWeight(s string) int {
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimLeft(s, "+-")
	s = strings.TrimLeft(s, "0")
	if len(s) > 6 {
		if neg {
			return -1
		}
		return maxBindingWeight + 1
	}
	n, _ := strconv.Atoi("0" + s)
	if neg {
		return -n
	}
	return n
}

// erlangBinary formats a binary the way Erlang's ~tp does: <<"text">> for
// printable text, <<1,2,3>> otherwise.
func erlangBinary(s string) string {
	printable := true
	for _, r := range s {
		if r < 0x20 || r == 0x7f || r == 0xfffd {
			printable = false
			break
		}
	}
	if s == "" {
		return "<<>>"
	}
	if printable {
		return `<<"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `">>`
	}
	parts := make([]string, len(s))
	for i := 0; i < len(s); i++ {
		parts[i] = strconv.Itoa(int(s[i]))
	}
	return "<<" + strings.Join(parts, ",") + ">>"
}

// ringEntry is a destination of a consistent hash exchange and its number of
// buckets. Entries keep the order in which their destinations were bound,
// like the plugin's bucket map.
type ringEntry struct {
	binding *Binding
	weight  int
}

// ringAdd adds b's destination unless it is already in the ring (a second
// binding to the same destination is ignored, as in the plugin). The caller
// holds e.mu.
func (e *Exchange) ringAdd(b *Binding) {
	for _, r := range e.ring {
		if r.binding.Queue == b.Queue && r.binding.Exchange == b.Exchange {
			return
		}
	}
	w := bindingWeight(b.RoutingKey)
	if w < 1 || w > maxBindingWeight {
		return
	}
	e.ring = append(e.ring, ringEntry{binding: b, weight: w})
	e.ringSize += w
}

// ringRemove drops b's destination: removing any of its bindings removes all
// its buckets, as in the plugin.
func (e *Exchange) ringRemove(b *Binding) {
	for i, r := range e.ring {
		if r.binding.Queue == b.Queue && r.binding.Exchange == b.Exchange {
			e.ringSize -= r.weight
			e.ring = append(e.ring[:i], e.ring[i+1:]...)
			return
		}
	}
}

// hashKey is the integer the consistent hash exchange jumps from: the
// plugin's value_to_hash followed by erlang:phash2 for non-integers.
func (e *Exchange) hashKey(r *router) int64 {
	if h, ok := e.Args["hash-header"]; ok {
		name, _ := stringValue(h)
		var headers model.Table
		if r.msg != nil {
			headers = r.msg.Properties.Headers
		}
		return erlangTermHash(headers[name], headers != nil && hasKey(headers, name))
	}
	if p, ok := e.Args["hash-property"]; ok {
		name, _ := stringValue(p)
		var props model.Properties
		if r.msg != nil {
			props = r.msg.Properties
		}
		switch name {
		case "message_id":
			return optionalString(props.MessageID)
		case "correlation_id":
			return optionalString(props.CorrelationID)
		case "timestamp":
			if props.Timestamp == 0 {
				return phashUndefined
			}
			// The plugin hashes integer_to_binary(Milliseconds div 1000).
			return int64(phash2Binary([]byte(strconv.FormatInt(int64(props.Timestamp), 10))))
		}
	}
	return int64(phash2Binary([]byte(r.keys[0])))
}

func hasKey(t model.Table, k string) bool { _, ok := t[k]; return ok }

func optionalString(s string) int64 {
	if s == "" {
		return phashUndefined
	}
	return int64(phash2Binary([]byte(s)))
}

// erlangTermHash returns what jump_consistent_hash seeds from for a header
// value: integers as they are, other values through erlang:phash2.
func erlangTermHash(v any, present bool) int64 {
	if !present {
		return phashUndefined
	}
	if i, ok := intValue(v); ok {
		return i
	}
	switch x := v.(type) {
	case bool:
		if x {
			return phashTrue
		}
		return phashFalse
	case nil:
		return phashUndefined
	}
	if s, ok := stringValue(v); ok {
		return int64(phash2Binary([]byte(s)))
	}
	// Floats, tables and arrays hash differently from RabbitMQ, but the same
	// value still always reaches the same queue.
	return int64(phash2Binary([]byte(fmt.Sprint(v))))
}

// matchOne returns the single binding a hashing or random exchange routes
// to. The caller holds e.mu for reading.
func (e *Exchange) matchOne(r *router) []*Binding {
	switch e.kind {
	case ConsistentHashType:
		if e.ringSize == 0 {
			return nil
		}
		bucket := jumpHash(e.hashKey(r), e.ringSize)
		for _, entry := range e.ring {
			if bucket < entry.weight {
				return []*Binding{entry.binding}
			}
			bucket -= entry.weight
		}
		return nil
	case ModulusHashType:
		if len(e.bindings) == 0 {
			return nil
		}
		sorted := e.sortedBindings()
		keys := make([][]byte, len(r.keys))
		for i, k := range r.keys {
			keys[i] = []byte(k)
		}
		return []*Binding{sorted[int(phash2BinaryList(keys))%len(sorted)]}
	case LocalRandomType:
		var queues []*Binding
		for _, b := range e.bindings {
			if b.Queue != nil && b.RoutingKey == "" {
				queues = append(queues, b)
			}
		}
		if len(queues) == 0 {
			return nil
		}
		return []*Binding{queues[rand.IntN(len(queues))]}
	}
	return nil
}

// sortedBindings orders the bindings like Erlang sorts their destinations'
// resource records: exchanges before queues, then by name. The caller holds
// e.mu for reading at least; the result is cached until the bindings change.
func (e *Exchange) sortedBindings() []*Binding {
	if p := e.sorted.Load(); p != nil {
		return *p
	}
	sorted := slices.Clone(e.bindings)
	slices.SortStableFunc(sorted, func(a, b *Binding) int {
		ka, na := destination(a)
		kb, nb := destination(b)
		if ka != kb {
			return strings.Compare(ka, kb)
		}
		return strings.Compare(na, nb)
	})
	e.sorted.Store(&sorted)
	return sorted
}

func destination(b *Binding) (kind, name string) {
	if b.Queue != nil {
		return "queue", b.Queue.Name
	}
	return "exchange", b.Exchange.Name
}
