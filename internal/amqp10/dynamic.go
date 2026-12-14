package amqp10

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Dynamic sources and targets, as RabbitMQ 4.3 supports them: a
// temporary-queue terminus gets an exclusive classic queue deleted with the
// link, and a rabbitmq:volatile-queue source a direct reply-to address whose
// messages go straight to the link, at most once.

const (
	capTemporaryQueue = "temporary-queue"
	capVolatileQueue  = "rabbitmq:volatile-queue"
	expiryLinkDetach  = "link-detach"
)

// symbols returns the symbols of a capabilities field: an array or a single
// symbol.
func symbols(v any) []string {
	switch x := v.(type) {
	case array:
		out := make([]string, 0, len(x.Items))
		for _, it := range x.Items {
			out = append(out, asString(it))
		}
		return out
	case symbol:
		return []string{string(x)}
	}
	return nil
}

func hasSymbol(v any, s string) bool {
	for _, x := range symbols(v) {
		if x == s {
			return true
		}
	}
	return false
}

// dynamicNodeProperties are the node properties RabbitMQ answers with.
func dynamicNodeProperties() orderedMap {
	return orderedMap{
		{Key: symbol("lifetime-policy"), Value: described{Desc: symbol("amqp:delete-on-close:list"), Value: []any{}}},
		{Key: symbol("supported-dist-modes"), Value: array{Code: 0xa3, Items: []any{symbol("move")}}},
	}
}

// outcomeSymbols are the outcomes RabbitMQ supports.
func outcomeSymbols() array {
	return array{Code: 0xa3, Items: []any{
		symbol("amqp:accepted:list"), symbol("amqp:rejected:list"),
		symbol("amqp:released:list"), symbol("amqp:modified:list"),
	}}
}

// dynamicQueueName names a temporary queue after the container and the link,
// as RabbitMQ does when they are short.
func dynamicQueueName(container, link string) string {
	if len(container)+len(link) < 150 {
		return "amq.dyn-" + container + "-" + link + "-" + secureToken()
	}
	return "amq.dyn.gen-" + secureToken()
}

func secureToken() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// declareDynamicQueue declares the exclusive queue of a temporary-queue
// terminus.
func (s *session) declareDynamicQueue(link string) (string, *amqpError) {
	c := s.c
	name := dynamicQueueName(c.container, link)
	if !c.srv.Broker.Auth().Can(c.user, c.vhost, "queue", name, "configure") {
		return "", s.accessRefused("configure", "queue", name)
	}
	if _, err := c.v.As(c.user).DeclarePluginQueue(name, true, true, nil, c.owner(), ""); err != nil {
		return "", brokerError(err)
	}
	return name, nil
}

// dynamicSource handles a consumer attach with a dynamic source. It returns
// the queue to consume from and the source to answer with, or handles a
// volatile source itself (volatile true).
func (s *session) dynamicSource(f *frame, l *link, source any) (queue string, reply any, volatile bool, err *amqpError) {
	fields := asList(source.(described).Value)
	caps := field(fields, 10)
	if field(fields, 0) == nil {
		durable, expiry, timeout := asUint(field(fields, 1)), asString(field(fields, 2)), asUint(field(fields, 3))
		settled := asUint(field(f.Fields, 3)) == 1
		if hasSymbol(caps, capVolatileQueue) && durable == 0 && expiry == expiryLinkDetach && timeout == 0 && settled {
			prefix := s.c.v.RegisterReplyTo(l)
			name := prefix + "." + broker.NewReplyKey()
			l.replyPrefix = prefix
			return name, described{Desc: uint64(descSource), Value: []any{
				"/queues/" + quoteURI(name), field(fields, 1), field(fields, 2), uint32(0), true,
				dynamicNodeProperties(), symbol("move"),
			}}, true, nil
		}
		if hasSymbol(caps, capTemporaryQueue) {
			name, err := s.declareDynamicQueue(l.name)
			if err != nil {
				return "", nil, false, err
			}
			return name, described{Desc: uint64(descSource), Value: []any{
				"/queues/" + quoteURI(name), uint32(0), symbol(expiryLinkDetach), uint32(0), true,
				dynamicNodeProperties(), symbol("move"), nil,
				described{Desc: uint64(descReleased), Value: []any{}}, outcomeSymbols(),
			}}, false, nil
		}
	}
	return "", nil, false, newError(condNotImplemented, "Dynamic source not supported: %s", erlTerminus("v1_0.source", fields, 10))
}

// dynamicTarget handles a publisher attach with a dynamic target: only
// temporary-queue is supported.
func (s *session) dynamicTarget(l *link, target any) (any, *amqpError) {
	fields := asList(target.(described).Value)
	if field(fields, 0) != nil || !hasSymbol(field(fields, 6), capTemporaryQueue) {
		return nil, newError(condNotImplemented, "Dynamic target not supported: %s", erlTerminus("v1_0.target", fields, 7))
	}
	name, err := s.declareDynamicQueue(l.name)
	if err != nil {
		return nil, err
	}
	l.dynamicQueue = name
	l.dest = destination{key: name, queue: name}
	return described{Desc: uint64(descTarget), Value: []any{
		"/queues/" + quoteURI(name), uint32(0), symbol(expiryLinkDetach), uint32(0), true,
		dynamicNodeProperties(), array{Code: 0xa3, Items: []any{symbol(capTemporaryQueue)}},
	}}, nil
}

// erlTerminus renders a terminus record the way RabbitMQ's error messages
// print it, with its depth limit: the first fields, the rest elided.
func erlTerminus(record string, fields []any, n int) string {
	vals := make([]string, n)
	for i := range vals {
		vals[i] = erlTerm(field(fields, i))
	}
	pad := "\n" + strings.Repeat(" ", 34)
	var b strings.Builder
	b.WriteString("{'" + record + "'," + vals[0] + ",")
	for i := 1; i <= 4 && i < n; i++ {
		b.WriteString(pad + vals[i] + ",")
	}
	shown := min(n, 8)
	b.WriteString(strings.Join(vals[5:shown], ","))
	if n > shown {
		b.WriteString(",...}")
	} else {
		b.WriteString("}")
	}
	return strings.Replace(b.String(), ",,", ",", 1)
}

// erlTerm renders a decoded AMQP value as RabbitMQ's AMQP 1.0 records hold
// it.
func erlTerm(v any) string {
	switch x := v.(type) {
	case nil:
		return "undefined"
	case bool:
		return fmt.Sprint(x)
	case uint32:
		return fmt.Sprintf("{uint,%d}", x)
	case uint8:
		return fmt.Sprintf("{ubyte,%d}", x)
	case uint64:
		return fmt.Sprintf("{ulong,%d}", x)
	case symbol:
		return fmt.Sprintf("{symbol,<<%q>>}", string(x))
	case string:
		return fmt.Sprintf("{utf8,<<%q>>}", x)
	}
	return "..."
}

// DeliverReply implements broker.ReplySink for a volatile source: the
// message is sent pre-settled while the link has credit and dropped
// otherwise, as RabbitMQ's volatile queue does.
func (l *link) DeliverReply(msg *model.Message) bool {
	s := l.s
	payload := encodeDelivery(model.Entry{Message: msg})
	s.mu.Lock()
	if l.detached || s.ended || s.c.closed.Load() {
		s.mu.Unlock()
		return false
	}
	if l.credit == 0 || s.remoteIncomingWindow == 0 {
		s.mu.Unlock()
		return true
	}
	id := s.nextDeliveryID
	var tag [4]byte
	binary.BigEndian.PutUint32(tag[:], id)
	if err := s.transferLocked(l.handle, id, tag[:], true, payload); err != nil {
		s.mu.Unlock()
		return false
	}
	s.nextDeliveryID++
	l.credit--
	l.deliveryCount++
	s.mu.Unlock()
	s.c.srv.Broker.Stats().Delivered.Add(1)
	return true
}
