package amqp10

import (
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// Messages read over the RabbitMQ stream protocol are AMQP 1.0 messages,
// as RabbitMQ writes them to a stream.

func init() { store.DecodeRawMessage = ParseRaw }

// ParseRaw parses a message a stream protocol client published, or returns
// nil when it is not an AMQP 1.0 message (RabbitMQ stores it anyway).
func ParseRaw(raw []byte) *model.Message {
	msg, _, err := parseMessage(raw)
	if err != nil {
		return nil
	}
	msg.AMQP10.Raw = raw
	return msg
}

// EncodeStream returns a stream message as stream protocol consumers read
// it: a message published over the stream protocol unchanged; any other
// with RabbitMQ's header (first-acquirer set, no delivery yet) and
// x-routing-key and x-exchange annotations ahead of the others.
func EncodeStream(msg *model.Message) []byte {
	a := msg.AMQP10
	if a != nil && a.Raw != nil {
		return a.Raw
	}
	annotations := orderedMap{
		{symbol("x-routing-key"), msg.RoutingKey},
		{symbol("x-exchange"), msg.Exchange},
	}
	var header []any
	if a != nil {
		header = []any{nil, nil, nil, true, uint32(0)}
		if a.Durable {
			header[0] = true
		}
		if a.Priority >= 0 {
			header[1] = uint8(a.Priority)
		}
		if a.TTL >= 0 {
			header[2] = uint32(a.TTL)
		}
		if a.Annotations != nil {
			kept, _ := rawMap(a.Annotations)
			for _, ent := range kept {
				if ent.Key == "x-exchange" || ent.Key == "x-routing-key" {
					continue
				}
				annotations = append(annotations, entry{raw(nil), raw(ent.Raw)})
			}
		}
	} else {
		h := msg.Properties.Headers
		header = []any{msg.Persistent(), nil, nil, true, uint32(0)}
		if msg.Properties.Priority != 0 {
			header[1] = msg.Properties.Priority
		}
		if ttl, ok := msg.TTL(); ok {
			header[2] = uint32(ttl / time.Millisecond)
		}
		if msg.Properties.Type != "" && msg.Properties.Type != amqp10Type {
			annotations = append(annotations, entry{symbol("x-basic-type"), msg.Properties.Type})
		}
		for _, k := range sortedKeys(h) {
			if _, dec := h[k].(model.Decimal); dec || len(k) < 2 || k[:2] != "x-" || brokerAnnotation(k) {
				continue
			}
			annotations = append(annotations, entry{symbol(k), from091(h[k])})
		}
		if cc, ok := h["CC"].([]any); ok {
			annotations = append(annotations, entry{symbol("x-cc"), from091(cc)})
		}
	}
	enc := &encoder{}
	enc.value(described{Desc: uint64(secHeader), Value: header})
	enc.raw(0x00)
	enc.value(uint64(secMessageAnn))
	encodeAnnotations(enc, annotations)
	if a != nil {
		enc.b = append(enc.b, a.Bare...)
		return enc.b
	}
	encodeBare091(enc, msg)
	return enc.b
}
