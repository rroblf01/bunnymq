package broker

import (
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

func TestFirehoseTracing(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	ex, ok := v.Exchange(TraceExchange)
	if !ok || !ex.Internal || !ex.Durable || ex.kind != "topic" {
		t.Fatalf("trace exchange: %+v", ex)
	}
	if _, err := v.Publish(TraceExchange, "x", &model.Message{}); err == nil {
		t.Fatal("published to the internal trace exchange")
	}
	tq := mustDeclareQueue(t, v, "trace", nil)
	if err := v.BindQueue("trace", TraceExchange, "#", nil); err != nil {
		t.Fatal(err)
	}
	src := TraceSource{Connection: "a -> b", User: "guest", Channel: 3}
	msg := &model.Message{Exchange: "amq.direct", RoutingKey: "k", Body: []byte("body"),
		Properties: model.Properties{MessageID: "m", DeliveryMode: 2}}
	v.SetTracing(true)
	v.TracePublish(src, "amq.direct", "k", msg, []*Queue{tq})
	v.TraceDeliver(src, "q", msg, true)
	// Trace messages are not traced again.
	v.TraceDeliver(src, "trace", &model.Message{Exchange: TraceExchange}, false)

	want := []struct {
		key    string
		header string
		value  any
	}{{"publish.amq.direct", "routed_queues", []any{"trace"}}, {"deliver.q", "redelivered", int32(1)}}
	for _, w := range want {
		e, _, ok := tq.Get(true)
		if !ok {
			t.Fatalf("%s: no trace", w.key)
		}
		h := e.Message.Properties.Headers
		if e.Message.RoutingKey != w.key || string(e.Message.Body) != "body" || e.Message.Persistent() {
			t.Fatalf("trace %q: %+v", w.key, e.Message)
		}
		if h["user"] != "guest" || h["connection"] != "a -> b" || h["channel"] != int32(3) || h["exchange_name"] != "amq.direct" {
			t.Fatalf("%s: headers %v", w.key, h)
		}
		if p := h["properties"].(model.Table); p["message_id"] != "m" || p["delivery_mode"] != int32(2) {
			t.Fatalf("%s: properties %v", w.key, p)
		}
		if got := h[w.header]; !equalValues(got, w.value) {
			t.Fatalf("%s: %s = %v", w.key, w.header, got)
		}
	}
	if _, _, ok := tq.Get(true); ok {
		t.Fatal("a trace message was traced")
	}

	// The setting survives a restart.
	b.Close()
	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	if !v2.Tracing() {
		t.Fatal("tracing lost on restart")
	}
}

func equalValues(a, b any) bool {
	x, ok1 := a.([]any)
	y, ok2 := b.([]any)
	if ok1 && ok2 {
		if len(x) != len(y) {
			return false
		}
		for i := range x {
			if x[i] != y[i] {
				return false
			}
		}
		return true
	}
	return a == b
}
