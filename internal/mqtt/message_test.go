package mqtt

import (
	"bytes"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

func TestMessageConversion(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	props := properties{
		propContentType: "application/json", propPayloadFormat: uint8(1), propResponseTopic: "reply/x.y",
		propCorrelationData: []byte("corr"), propMessageExpiry: uint32(60),
		propUserProperty: [][2]string{{"k", "v1"}, {"j", "w"}, {"k", "v2"}},
	}
	m := newMessage("a/b.c", []byte("x"), 1, props, now)
	p := m.Properties
	if m.RoutingKey != "a.b.c" || p.DeliveryMode != 2 || p.ContentType != "application/json" || p.CorrelationID != "corr" ||
		p.Expiration != "60000" || p.Timestamp != 1_700_000_000 || p.Headers["k"] != "v1" || p.Headers["x-reply-to-topic"] != "reply.x.y" {
		t.Fatalf("0-9-1 view %+v rk=%s", p, m.RoutingKey)
	}
	// Forwarded to MQTT 5 with the remaining expiry.
	out := deliveryProperties(m, now.Add(10*time.Second))
	r := &reader{b: append([]byte{byte(len(out))}, out...)}
	got := parseProperties(r, 5)
	if got[propMessageExpiry] != uint32(50) || got[propPayloadFormat] != uint8(1) || got[propResponseTopic] != "reply/x.y" ||
		!bytes.Equal(got[propCorrelationData].([]byte), []byte("corr")) || len(got[propUserProperty].([][2]string)) != 3 {
		t.Fatalf("forwarded %v", got)
	}
	if q := newMessage("t", nil, 0, nil, now); q.Properties.DeliveryMode != 1 || q.Properties.Headers != nil {
		t.Fatalf("qos0 %+v", q.Properties)
	}
	// From AMQP 0-9-1.
	amqp := &model.Message{Properties: model.Properties{ContentType: "text/plain", Expiration: "1000", Headers: model.Table{
		"x-reply-to-topic": "r.q", "x-correlation-id": "c", "n": int32(5), "b": true, "skip": []any{1},
	}}}
	out = deliveryProperties(amqp, now)
	r = &reader{b: append([]byte{byte(len(out))}, out...)}
	got = parseProperties(r, 5)
	ups := got[propUserProperty].([][2]string)
	if got[propResponseTopic] != "r/q" || string(got[propCorrelationData].([]byte)) != "c" || got[propMessageExpiry] != nil ||
		len(ups) != 2 || ups[0] != [2]string{"b", "true"} || ups[1] != [2]string{"n", "5"} {
		t.Fatalf("from 0-9-1 %v", got)
	}
}
