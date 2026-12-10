package broker

import (
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

func newSemanticsBroker(t *testing.T) (*Broker, *VHost) {
	t.Helper()
	b := openTestBroker(t, t.TempDir())
	t.Cleanup(b.Close)
	v, _ := b.VHost("/")
	return b, v
}

func mustDeclareQueue(t *testing.T, v *VHost, name string, args model.Table) *Queue {
	t.Helper()
	q, err := v.DeclareQueue(name, false, false, false, false, args, "")
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func waitReady(t *testing.T, q *Queue, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ready, _ := q.Depth(); ready == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	ready, _ := q.Depth()
	t.Fatalf("queue %q has %d ready messages, want %d", q.Name, ready, want)
}

func TestTTLExpiresWithoutConsumers(t *testing.T) {
	_, v := newSemanticsBroker(t)
	if _, err := v.DeclareExchange("dlx", "direct", false, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	target := mustDeclareQueue(t, v, "target", nil)
	if err := v.BindQueue("target", "dlx", "target", nil); err != nil {
		t.Fatal(err)
	}
	delay := mustDeclareQueue(t, v, "delay", model.Table{
		"x-message-ttl": int32(50), "x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "target",
	})
	if _, err := v.Publish("", "delay", &model.Message{RoutingKey: "delay", Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	waitReady(t, target, 1)
	waitReady(t, delay, 0)
}

func TestDeadLetterToDefaultExchange(t *testing.T) {
	_, v := newSemanticsBroker(t)
	target := mustDeclareQueue(t, v, "retry", nil)
	mustDeclareQueue(t, v, "delay", model.Table{
		"x-message-ttl": int32(20), "x-dead-letter-exchange": "", "x-dead-letter-routing-key": "retry",
	})
	if _, err := v.Publish("", "delay", &model.Message{RoutingKey: "delay", Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	waitReady(t, target, 1)
	e, _, _ := target.Get(true)
	if e.Message.Exchange != "" || e.Message.RoutingKey != "retry" {
		t.Fatalf("dead-lettered message has exchange=%q key=%q", e.Message.Exchange, e.Message.RoutingKey)
	}
}

func TestXDeathCountsRepeatedDeaths(t *testing.T) {
	_, v := newSemanticsBroker(t)
	if _, err := v.DeclareExchange("dlx", "direct", false, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	q := mustDeclareQueue(t, v, "work", model.Table{"x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "work"})
	if err := v.BindQueue("work", "dlx", "work", nil); err != nil {
		t.Fatal(err)
	}
	msg := &model.Message{Exchange: "", RoutingKey: "work", Body: []byte("x"),
		Properties: model.Properties{Expiration: "60000"}}
	if _, err := v.Publish("", "work", msg); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		e, _, ok := q.Get(false)
		if !ok {
			t.Fatalf("death %d: no message", i)
		}
		q.Reject(nil, e.ID, false)
	}
	e, _, ok := q.Get(true)
	if !ok {
		t.Fatal("no message after dead-lettering")
	}
	h := e.Message.Properties.Headers
	deaths, _ := h["x-death"].([]any)
	if len(deaths) != 1 {
		t.Fatalf("x-death has %d entries, want 1: %#v", len(deaths), deaths)
	}
	d := deaths[0].(model.Table)
	if intArg(d["count"]) != 3 || d["reason"] != "rejected" || d["queue"] != "work" {
		t.Fatalf("unexpected x-death entry %#v", d)
	}
	if d["original-expiration"] != "60000" || e.Message.Properties.Expiration != "" {
		t.Fatalf("expiration not moved to original-expiration: %#v, expiration=%q", d, e.Message.Properties.Expiration)
	}
	if h["x-first-death-reason"] != "rejected" || h["x-first-death-queue"] != "work" || h["x-last-death-queue"] != "work" {
		t.Fatalf("missing first/last death headers: %#v", h)
	}
	if e.Message.Exchange != "dlx" {
		t.Fatalf("dead-lettered message exchange=%q, want dlx", e.Message.Exchange)
	}
}

func TestDeadLetterCycleWithoutRejectionIsDropped(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "loop", model.Table{
		"x-message-ttl": int32(10), "x-dead-letter-exchange": "", "x-dead-letter-routing-key": "loop",
	})
	if _, err := v.Publish("", "loop", &model.Message{RoutingKey: "loop", Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	waitReady(t, q, 0)
}

func TestOverflowRejectPublish(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "bounded", model.Table{"x-max-length": int32(1), "x-overflow": "reject-publish"})
	if r, err := v.PublishMessage("", "bounded", &model.Message{Body: []byte("first")}); err != nil || r.Rejected != 0 {
		t.Fatalf("first publish: %+v %v", r, err)
	}
	r, err := v.PublishMessage("", "bounded", &model.Message{Body: []byte("second")})
	if err != nil || r.Routed != 1 || r.Rejected != 1 {
		t.Fatalf("second publish: %+v %v, want routed=1 rejected=1", r, err)
	}
	e, _, _ := q.Get(true)
	if string(e.Message.Body) != "first" {
		t.Fatalf("head=%q, want first", e.Message.Body)
	}
}

func TestOverflowRejectPublishDLX(t *testing.T) {
	_, v := newSemanticsBroker(t)
	dead := mustDeclareQueue(t, v, "dead", nil)
	mustDeclareQueue(t, v, "bounded", model.Table{
		"x-max-length": int32(1), "x-overflow": "reject-publish-dlx",
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "dead",
	})
	v.Publish("", "bounded", &model.Message{Body: []byte("first")})
	v.Publish("", "bounded", &model.Message{Body: []byte("second")})
	waitReady(t, dead, 1)
	e, _, _ := dead.Get(true)
	if string(e.Message.Body) != "second" {
		t.Fatalf("dead-lettered %q, want second", e.Message.Body)
	}
}

func TestOverflowDropHeadByDefault(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "bounded", model.Table{"x-max-length": int32(1)})
	v.Publish("", "bounded", &model.Message{Body: []byte("first")})
	v.Publish("", "bounded", &model.Message{Body: []byte("second")})
	e, _, _ := q.Get(true)
	if string(e.Message.Body) != "second" {
		t.Fatalf("head=%q, want second", e.Message.Body)
	}
}

func TestExclusiveQueueIsLockedToOwner(t *testing.T) {
	_, v := newSemanticsBroker(t)
	if _, err := v.DeclareQueue("excl", false, false, true, false, nil, "conn-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := v.QueueFor("excl", "conn-2"); err == nil || err.Code != CodeResourceLocked {
		t.Fatalf("other connection: err=%v, want 405", err)
	}
	if _, err := v.QueueFor("excl", "conn-1"); err != nil {
		t.Fatalf("owner: %v", err)
	}
}

func TestServerNamedQueueKeepsClientFlags(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q, err := v.DeclareQueue("", false, true, false, false, nil, "c1")
	if err != nil {
		t.Fatal(err)
	}
	if q.Exclusive || q.AutoDelete || !q.Durable {
		t.Fatalf("flags exclusive=%v autoDelete=%v durable=%v", q.Exclusive, q.AutoDelete, q.Durable)
	}
}

func TestPolicyConflictResolution(t *testing.T) {
	_, v := newSemanticsBroker(t)
	if err := v.SetPolicy(Policy{Name: "p", Pattern: ".*", ApplyTo: "queues", Definition: model.Table{
		"max-length": 100, "message-ttl": 10, "dead-letter-exchange": "from-policy",
	}}); err != nil {
		t.Fatal(err)
	}
	q := mustDeclareQueue(t, v, "pq", model.Table{
		"x-max-length": int32(5), "x-message-ttl": int32(1000), "x-dead-letter-exchange": "from-arg",
	})
	o := q.Options()
	if o.MaxLength != 5 || o.MessageTTL != 10*time.Millisecond || o.DeadLetterExchange != "from-arg" {
		t.Fatalf("effective options %+v", o)
	}
}

func TestOnlyHighestPriorityPolicyApplies(t *testing.T) {
	_, v := newSemanticsBroker(t)
	v.SetPolicy(Policy{Name: "low", Pattern: ".*", Priority: 1, Definition: model.Table{"max-length": 7, "message-ttl": 99}})
	v.SetPolicy(Policy{Name: "high", Pattern: ".*", Priority: 5, Definition: model.Table{"max-length": 3}})
	q := mustDeclareQueue(t, v, "pq", nil)
	o := q.Options()
	if o.MaxLength != 3 || o.HasMessageTTL {
		t.Fatalf("policies were merged: %+v", o)
	}
}

func TestExchangePolicyKeepsDeclaredArguments(t *testing.T) {
	_, v := newSemanticsBroker(t)
	v.DeclareExchange("ae", "fanout", false, false, false, false, nil)
	alt := mustDeclareQueue(t, v, "alt", nil)
	v.BindQueue("alt", "ae", "", nil)
	if err := v.SetPolicy(Policy{Name: "pe", Pattern: "^ex$", ApplyTo: "exchanges", Definition: model.Table{"alternate-exchange": "ae"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareExchange("ex", "direct", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareExchange("ex", "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("redeclare with policy applied: %v", err)
	}
	if _, err := v.Publish("ex", "nowhere", &model.Message{Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	waitReady(t, alt, 1)
}

func TestPriorityAboveMaximumIsCapped(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "prio", model.Table{"x-max-priority": int32(5)})
	v.Publish("", "prio", &model.Message{Body: []byte("five"), Properties: model.Properties{Priority: 5}})
	v.Publish("", "prio", &model.Message{Body: []byte("nine"), Properties: model.Properties{Priority: 9}})
	e, _, _ := q.Get(true)
	if string(e.Message.Body) != "five" {
		t.Fatalf("head=%q: priority 9 must be treated as 5 and keep FIFO order", e.Message.Body)
	}
}

func TestLowerOfQueueAndMessageTTLApplies(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "ttl", model.Table{"x-message-ttl": int32(60000)})
	v.Publish("", "ttl", &model.Message{Body: []byte("x"), Properties: model.Properties{Expiration: "20"}})
	waitReady(t, q, 0)
}

func TestQueueExpiresWhenUnusedEvenWithMessages(t *testing.T) {
	_, v := newSemanticsBroker(t)
	mustDeclareQueue(t, v, "idle", model.Table{"x-expires": int32(100)})
	v.Publish("", "idle", &model.Message{Body: []byte("x")})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := v.Queue("idle"); !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("unused queue with x-expires was not deleted")
}

type nopSink struct{}

func (nopSink) CanDeliver(*Consumer) bool            { return false }
func (nopSink) Deliver(*Consumer, model.Entry) error { return nil }

func TestQueueWithConsumerDoesNotExpire(t *testing.T) {
	_, v := newSemanticsBroker(t)
	// Long enough for the consumer to be added on a loaded machine.
	q := mustDeclareQueue(t, v, "busy", model.Table{"x-expires": int32(500)})
	c := &Consumer{Tag: "c", Queue: q, Sink: nopSink{}}
	if err := q.AddConsumer(c); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	if _, ok := v.Queue("busy"); !ok {
		t.Fatal("queue with a consumer expired")
	}
}

func TestTransientObjectsDoNotSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	v.DeclareQueue("transient", false, false, false, false, nil, "")
	v.DeclareQueue("durable", false, true, false, false, nil, "")
	v.DeclareExchange("transient.ex", "direct", false, false, false, false, nil)
	v.DeclareExchange("durable.ex", "direct", false, true, false, false, nil)
	v.BindQueue("durable", "durable.ex", "k", nil)
	b.Close()

	b = openTestBroker(t, dir)
	defer b.Close()
	v, _ = b.VHost("/")
	if _, ok := v.Queue("transient"); ok {
		t.Fatal("transient queue survived a restart")
	}
	if _, ok := v.Exchange("transient.ex"); ok {
		t.Fatal("transient exchange survived a restart")
	}
	if _, ok := v.Queue("durable"); !ok {
		t.Fatal("durable queue lost")
	}
	ex, _ := v.Exchange("durable.ex")
	if ex == nil || len(ex.Bindings()) != 1 {
		t.Fatal("durable binding lost")
	}
}

func TestExpiredDurableMessageIsNotRecovered(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	q, _ := v.DeclareQueue("d", false, true, false, false, model.Table{"x-message-ttl": int32(20)}, "")
	v.Publish("", "d", &model.Message{Body: []byte("x"), Properties: model.Properties{DeliveryMode: 2}})
	waitReady(t, q, 0)
	b.Close()

	b = openTestBroker(t, dir)
	defer b.Close()
	v, _ = b.VHost("/")
	q, _ = v.Queue("d")
	if ready, _ := q.Depth(); ready != 0 {
		t.Fatalf("expired message resurrected after restart: %d ready", ready)
	}
}

func TestAutoDeleteExchangeGoesWithLastQueueBinding(t *testing.T) {
	_, v := newSemanticsBroker(t)
	v.DeclareExchange("auto", "direct", false, false, true, false, nil)
	mustDeclareQueue(t, v, "q", nil)
	v.BindQueue("q", "auto", "k", nil)
	if err := v.DeleteQueue("q", false, false); err != nil {
		t.Fatal(err)
	}
	if _, ok := v.Exchange("auto"); ok {
		t.Fatal("auto-delete exchange survived the deletion of its last bound queue")
	}
}

func TestDefaultExchangeCannotBeBound(t *testing.T) {
	_, v := newSemanticsBroker(t)
	mustDeclareQueue(t, v, "q", nil)
	if err := v.BindQueue("q", "", "q", nil); err == nil || err.Code != CodeAccessRefused {
		t.Fatalf("bind to default exchange: err=%v, want 403", err)
	}
}

func TestUnbindMatchesArguments(t *testing.T) {
	_, v := newSemanticsBroker(t)
	v.DeclareExchange("h", "headers", false, false, false, false, nil)
	mustDeclareQueue(t, v, "q", nil)
	v.BindQueue("q", "h", "", model.Table{"a": "1"})
	v.BindQueue("q", "h", "", model.Table{"a": "2"})
	if err := v.UnbindQueue("q", "h", "", model.Table{"a": "2"}); err != nil {
		t.Fatal(err)
	}
	ex, _ := v.Exchange("h")
	bs := ex.Bindings()
	if len(bs) != 1 || bs[0].Args["a"] != "1" {
		t.Fatalf("wrong binding removed: %#v", bs)
	}
}

func TestHeadersMatchSemantics(t *testing.T) {
	cases := []struct {
		name    string
		binding model.Table
		headers model.Table
		want    bool
	}{
		{"all ignores x- keys", model.Table{"x-match": "all", "k": "v", "x-other": "z"}, model.Table{"k": "v"}, true},
		{"all-with-x includes x- keys", model.Table{"x-match": "all-with-x", "x-other": "z"}, model.Table{"x-other": "z"}, true},
		{"any-with-x", model.Table{"x-match": "any-with-x", "x-a": "1", "b": "2"}, model.Table{"x-a": "1"}, true},
		{"integer widths compare by value", model.Table{"n": int8(5)}, model.Table{"n": int64(5)}, true},
		{"void value matches presence", model.Table{"k": nil}, model.Table{"k": "anything"}, true},
		{"any without match", model.Table{"x-match": "any", "a": "1"}, model.Table{"a": "2"}, false},
		{"all with no conditions", model.Table{"x-match": "all"}, model.Table{}, true},
	}
	for _, tc := range cases {
		if got := headersMatch(tc.binding, tc.headers); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestQueueArgumentsAreValidated(t *testing.T) {
	_, v := newSemanticsBroker(t)
	for _, args := range []model.Table{
		{"x-message-ttl": "5"},
		{"x-expires": int64(0)},
		{"x-max-length": int64(-1)},
		{"x-max-priority": int64(300)},
		{"x-overflow": "nope"},
		{"x-dead-letter-exchange": int64(5)},
		{"x-dead-letter-routing-key": "k"},
		{"x-queue-mode": "fast"},
		{"x-single-active-consumer": "yes"},
	} {
		_, err := v.DeclareQueue("args", false, true, false, false, args, "")
		if err == nil || err.Code != CodePreconditionFail {
			t.Fatalf("args %v: err = %v, want PRECONDITION_FAILED", args, err)
		}
	}
	ok := model.Table{"x-message-ttl": int32(5), "x-expires": float64(1000), "x-overflow": "reject-publish",
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "k", "x-custom": "anything"}
	if _, err := v.DeclareQueue("args", false, true, false, false, ok, ""); err != nil {
		t.Fatalf("valid args refused: %v", err)
	}
}

func TestQueueTypeIsRecordedAsClassic(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "typed", nil)
	if q.Args["x-queue-type"] != "classic" {
		t.Fatalf("args = %v, want x-queue-type classic like RabbitMQ 4", q.Args)
	}
	if _, err := v.DeclareQueue("typed", false, false, false, false, model.Table{"x-queue-type": "classic"}, ""); err != nil {
		t.Fatalf("redeclare with explicit classic: %v", err)
	}
	if _, err := v.DeclareQueue("typed", false, false, false, false, nil, ""); err != nil {
		t.Fatalf("redeclare without type: %v", err)
	}
}

func TestRedeclareEquivalenceFollowsRabbitMQ(t *testing.T) {
	_, v := newSemanticsBroker(t)
	if _, err := v.DeclareExchange("x", "direct", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareExchange("x", "fanout", true, false, false, false, nil); err != nil {
		t.Fatalf("passive declare compared properties: %v", err)
	}
	if _, err := v.DeclareExchange("x", "direct", false, true, false, false, model.Table{"x-foo": int32(1)}); err != nil {
		t.Fatalf("unchecked exchange argument refused: %v", err)
	}
	_, err := v.DeclareExchange("x", "direct", false, false, false, false, nil)
	if err == nil || err.Text != "inequivalent arg 'durable' for exchange 'x' in vhost '/': received 'false' but current is 'true'" {
		t.Fatalf("durable mismatch = %v", err)
	}

	if _, err := v.DeclareQueue("q", false, true, false, false, model.Table{"x-message-ttl": int32(1000)}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareQueue("q", false, true, false, false, model.Table{"x-message-ttl": int64(1000), "x-foo": "bar", "x-delivery-limit": int32(3)}, ""); err != nil {
		t.Fatalf("equivalent queue refused: %v", err)
	}
	_, err = v.DeclareQueue("q", false, true, false, false, nil, "")
	if err == nil || err.Text != "inequivalent arg 'x-message-ttl' for queue 'q' in vhost '/': received none but current is the value '1000' of type 'signedint'" {
		t.Fatalf("missing ttl = %v", err)
	}
	if _, err = v.DeclareQueue("q", false, true, true, false, model.Table{"x-message-ttl": int32(1000)}, ""); err == nil || err.Code != CodeResourceLocked {
		t.Fatalf("exclusive mismatch = %v", err)
	}
}
