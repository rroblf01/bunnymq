package broker

import (
	"fmt"
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

func TestConsistentHashNeedsPlugin(t *testing.T) {
	b, v := newSemanticsBroker(t)
	if _, err := v.DeclareExchange("ch", ConsistentHashType, false, false, false, false, nil); err == nil || err.Code != CodeCommandInvalid {
		t.Fatalf("declared without the plugin: %v", err)
	}
	b.cfg.ConsistentHashExchange = true
	if _, err := v.DeclareExchange("ch", ConsistentHashType, false, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	for _, typ := range []string{ModulusHashType, LocalRandomType} {
		if _, err := v.DeclareExchange(typ, typ, false, false, false, false, nil); err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
	}
}

func TestHashExchangeValidation(t *testing.T) {
	b, v := newSemanticsBroker(t)
	b.cfg.ConsistentHashExchange = true
	declare := func(name string, args model.Table) *Error {
		_, err := v.DeclareExchange(name, ConsistentHashType, false, false, false, false, args)
		return err
	}
	if err := declare("both", model.Table{"hash-header": "h", "hash-property": "message_id"}); err == nil || err.Text != "hash-header and hash-property are mutually exclusive" {
		t.Fatalf("both: %v", err)
	}
	if err := declare("prop", model.Table{"hash-property": "nope"}); err == nil || err.Text != "Unsupported property: nope" {
		t.Fatalf("property: %v", err)
	}
	if err := declare("bad", model.Table{"hash-header": int32(1)}); err == nil || err.Code != CodeInternalError {
		t.Fatalf("non-string header: %v", err)
	}
	if err := declare("ch", nil); err != nil {
		t.Fatal(err)
	}
	mustDeclareQueue(t, v, "q", nil)
	for key, want := range map[string]string{
		"":      "The binding key must be an integer: <<>>",
		"abc":   `The binding key must be an integer: <<"abc">>`,
		"0":     "The binding key must be greater than 0",
		"-3":    "The binding key must be greater than 0",
		"10001": "The binding key must not exceed 10000",
		"10000": "",
		"+7":    "",
	} {
		err := v.BindQueue("q", "ch", key, nil)
		if (err == nil) != (want == "") || (err != nil && err.Text != want) {
			t.Fatalf("key %q: %v, want %q", key, err, want)
		}
	}
}

func TestLocalRandomBindings(t *testing.T) {
	_, v := newSemanticsBroker(t)
	if _, err := v.DeclareExchange("lr", LocalRandomType, false, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareExchange("dst", "fanout", false, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	mustDeclareQueue(t, v, "q", nil)
	mustDeclareQueue(t, v, "qq", model.Table{"x-queue-type": "quorum"})
	if err := v.BindQueue("q", "lr", "k", nil); err == nil || err.Text != "Non empty binding 'k' key not permitted" {
		t.Fatalf("key: %v", err)
	}
	if err := v.BindQueue("qq", "lr", "", nil); err == nil || err.Text != "Queue type rabbit_quorum_queue not valid for this exchange type" {
		t.Fatalf("quorum: %v", err)
	}
	if err := v.BindExchange("dst", "lr", "", nil); err == nil || err.Text != "Destination not found" {
		t.Fatalf("exchange: %v", err)
	}
	if err := v.BindQueue("q", "lr", "", nil); err != nil {
		t.Fatal(err)
	}
	if n, err := v.Publish("lr", "any", &model.Message{Body: []byte("x")}); err != nil || n != 1 {
		t.Fatalf("publish: %d %v", n, err)
	}
}

func TestHashExchangesRouteToOneQueue(t *testing.T) {
	b, v := newSemanticsBroker(t)
	b.cfg.ConsistentHashExchange = true
	for _, typ := range []string{ConsistentHashType, ModulusHashType} {
		if _, err := v.DeclareExchange(typ, typ, false, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
		for i := range 3 {
			name := fmt.Sprintf("%s.%d", typ, i)
			mustDeclareQueue(t, v, name, nil)
			if err := v.BindQueue(name, typ, "1", nil); err != nil {
				t.Fatal(err)
			}
		}
		where := map[string]int{}
		for i := range 300 {
			if n, err := v.Publish(typ, fmt.Sprint(i), &model.Message{}); err != nil || n != 1 {
				t.Fatalf("%s: publish routed to %d: %v", typ, n, err)
			}
		}
		for i := range 3 {
			q, _ := v.Queue(fmt.Sprintf("%s.%d", typ, i))
			where[q.Name], _ = q.Depth()
		}
		for name, n := range where {
			if n == 0 {
				t.Fatalf("%s: queue %s got nothing: %v", typ, name, where)
			}
		}
		// Removing every binding makes the exchange unroutable.
		for i := range 3 {
			if err := v.UnbindQueue(fmt.Sprintf("%s.%d", typ, i), typ, "1", nil); err != nil {
				t.Fatal(err)
			}
		}
		if n, _ := v.Publish(typ, "k", &model.Message{}); n != 0 {
			t.Fatalf("%s: routed with no bindings", typ)
		}
	}
}

func TestSenderSelectedDistribution(t *testing.T) {
	_, v := newSemanticsBroker(t)
	for _, name := range []string{"a", "b", "c"} {
		mustDeclareQueue(t, v, name, nil)
		if err := v.BindQueue(name, "amq.direct", name, nil); err != nil {
			t.Fatal(err)
		}
	}
	msg := &model.Message{Properties: model.Properties{Headers: model.Table{"CC": []any{"b"}, "BCC": []any{"c", int32(1)}}}}
	if n, err := v.Publish("amq.direct", "a", msg); err != nil || n != 3 {
		t.Fatalf("routed to %d: %v", n, err)
	}
	for _, name := range []string{"a", "b", "c"} {
		q, _ := v.Queue(name)
		e, _, ok := q.Get(true)
		if !ok {
			t.Fatalf("%s: empty", name)
		}
		h := e.Message.Properties.Headers
		if _, ok := h["BCC"]; ok || h["CC"] == nil {
			t.Fatalf("%s: headers %v", name, h)
		}
	}
	if _, ok := msg.Properties.Headers["BCC"]; !ok {
		t.Fatal("the publisher's message was modified")
	}
	bad := &model.Message{Properties: model.Properties{Headers: model.Table{"CC": "b"}}}
	if _, err := v.Publish("amq.direct", "a", bad); err == nil || err.Text != `invalid message: {unacceptable_type_in_header,"CC",longstr}` {
		t.Fatalf("CC string: %v", err)
	}
}
