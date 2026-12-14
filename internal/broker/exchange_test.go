package broker

import (
	"fmt"
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

func TestTopicPatterns(t *testing.T) {
	cases := []struct {
		p, k string
		want bool
	}{
		{"test.#", "test.a", true},
		{"stock.*.nyse", "stock.ibm.nyse", true},
		{"#", "", true},
		{"a.#", "a", true},
		{"a.*", "a.b", true},
		{"a.*", "a.b.c", false},
		// RabbitMQ: the empty key has no words.
		{"*", "", false},
		{"#.*", "", false},
		{"#.", "", false},
		{"", "", true},
		{"*", "a", true},
		{"*.", "a.", true},
		{"a.#.b", "a.b", true},
		{"a.#.#.b", "a.x.y.b", true},
		{"*.#.*", "a", false},
		{"a..b", "a..b", true},
	}
	for _, c := range cases {
		if got := topicMatch(c.p, c.k); got != c.want {
			t.Errorf("topicMatch(%q,%q)=%v want %v", c.p, c.k, got, c.want)
		}
	}
}

func TestRoutingIndexesFollowBindings(t *testing.T) {
	for _, typ := range []string{"direct", "topic", "fanout", "headers"} {
		e := newExchange(nil, "x", typ, false, false, false, nil)
		q1, q2 := &Queue{Name: "q1"}, &Queue{Name: "q2"}
		args := model.Table{"x-match": "any", "k": "v"}
		e.BindQueue(q1, "a.b", args)
		e.BindQueue(q1, "a.b", args) // duplicate: ignored
		e.BindQueue(q2, "a.b", args)
		e.BindQueue(q2, "a.*", args)
		if n := len(e.Bindings()); n != 3 {
			t.Fatalf("%s: %d bindings", typ, n)
		}
		headers := model.Table{"k": "v"}
		got := len(e.match(&router{keys: []string{"a.b"}, headers: headers}))
		want := map[string]int{"direct": 2, "topic": 3, "fanout": 3, "headers": 3}[typ]
		if got != want {
			t.Fatalf("%s: %d matches, want %d", typ, got, want)
		}
		if !e.UnbindQueue(q1, "a.b", args) || e.UnbindQueue(q1, "a.b", args) {
			t.Fatalf("%s: unbind", typ)
		}
		e.removeDestination(q2, nil)
		if n := len(e.match(&router{keys: []string{"a.b"}, headers: headers})); n != 0 || len(e.Bindings()) != 0 {
			t.Fatalf("%s: %d matches after removing every binding", typ, n)
		}
		if e.topic != nil && !e.topic.empty() {
			t.Fatalf("topic trie not pruned: %+v", e.topic)
		}
		if len(e.direct) != 0 || len(e.byKey) != 0 {
			t.Fatalf("%s: indexes not emptied", typ)
		}
	}
}

func BenchmarkTopicRouting(b *testing.B) {
	e := newExchange(nil, "amq.topic", "topic", true, false, false, nil)
	for i := 0; i < 10000; i++ {
		e.BindQueue(&Queue{}, fmt.Sprintf("sensors.%d.*", i), nil)
	}
	e.BindQueue(&Queue{}, "sensors.#", nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if len(e.match(&router{keys: []string{"sensors.42.temperature"}})) != 2 {
			b.Fatal("wrong match")
		}
	}
}
