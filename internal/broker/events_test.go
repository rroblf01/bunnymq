package broker

import (
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

func openEventBroker(t *testing.T, dir string, events bool) *Broker {
	t.Helper()
	au, err := auth.New(dir, []auth.SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{auth.TagAdministrator}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(Config{DefaultVHost: "/", NodeName: "rabbit@test", EventExchange: events}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func nextEvent(t *testing.T, q *Queue) *model.Message {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if e, _, ok := q.Get(true); ok {
			return e.Message
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no event")
	return nil
}

func TestEventExchange(t *testing.T) {
	dir := t.TempDir()
	b := openEventBroker(t, dir, true)
	v, _ := b.VHost("/")
	if ex, ok := v.Exchange(EventExchange); !ok || !ex.Internal || !ex.Durable {
		t.Fatal("no event exchange")
	}
	q, err := v.DeclareQueue("events", false, true, false, false, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := v.BindQueue("events", EventExchange, "#", nil); err != nil {
		t.Fatal(err)
	}
	// The binding.created event of the setup itself, after its
	// queue.created when that was published after the binding: events are
	// published asynchronously.
	for nextEvent(t, q).RoutingKey != "binding.created" {
	}

	s := v.As("alice")
	if _, err := s.DeclareExchange("x", "direct", false, true, false, false, model.Table{"alternate-exchange": "ae"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeclareExchange("x", "direct", false, true, false, false, model.Table{"alternate-exchange": "ae"}); err != nil {
		t.Fatal(err) // redeclaring emits nothing
	}
	if err := s.DeleteExchange("x", false); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"exchange.created", "parameter.set", "exchange.deleted", "parameter.cleared"} {
		m := nextEvent(t, q)
		h := m.Properties.Headers
		if m.RoutingKey != want || h["user_who_performed_action"] != "alice" || h["vhost"] != "/" || m.Properties.DeliveryMode != 2 || len(m.Body) != 0 {
			t.Fatalf("got %s %v, want %s", m.RoutingKey, h, want)
		}
		if _, ok := h["timestamp_in_ms"].(int64); !ok || m.Properties.Timestamp == 0 {
			t.Fatalf("%s: no timestamp", want)
		}
		if want == "exchange.created" {
			args, _ := h["arguments"].([]any)
			if len(args) != 1 || args[0] != `{<<"alternate-exchange">>,longstr,<<"ae">>}` {
				t.Fatalf("arguments %v", args)
			}
		}
	}

	if err := b.DeclareVHostAs("bob", "other"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"", "amq.direct", "amq.topic", "amq.match", "amq.headers", "amq.fanout", TraceExchange} {
		if m := nextEvent(t, q); m.RoutingKey != "exchange.created" || m.Properties.Headers["name"] != want {
			t.Fatalf("got %s %v, want exchange %q", m.RoutingKey, m.Properties.Headers["name"], want)
		}
	}
	if m := nextEvent(t, q); m.RoutingKey != "vhost.created" ||
		m.Properties.Headers["metadata"] != `#{description => <<>>,tags => [],default_queue_type => <<"classic">>}` {
		t.Fatalf("got %s %v", m.RoutingKey, m.Properties.Headers)
	}
	if _, ok := b.VHost("other"); !ok {
		t.Fatal("vhost")
	}
	if o, _ := b.VHost("other"); func() bool { _, ok := o.Exchange(EventExchange); return ok }() {
		t.Fatal("the event exchange is only in the default vhost")
	}
	b.Close()

	// Without the plugin the exchange is gone, and so is its binding.
	b2 := openEventBroker(t, dir, false)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	if _, ok := v2.Exchange(EventExchange); ok {
		t.Fatal("event exchange without the plugin")
	}
	if _, ok := v2.Queue("events"); !ok {
		t.Fatal("queue lost")
	}
}

func TestErlangFormatting(t *testing.T) {
	got := ErlangTable(model.Table{"b": int32(1), "a": model.Table{"t": true}, "c": []any{"x", int64(2)}, "d": 1.5})
	want := []string{
		`{<<"a">>,table,[{<<"t">>,bool,true}]}`,
		`{<<"b">>,signedint,1}`,
		`{<<"c">>,array,[{longstr,<<"x">>},{long,2}]}`,
		`{<<"d">>,double,1.5}`,
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%d: %v, want %v", i, got[i], want[i])
		}
	}
}
