package broker

import (
	"math"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

func declareDelayed(t *testing.T, v *VHost, name, typ string, durable bool) *Exchange {
	t.Helper()
	e, err := v.DeclareExchange(name, DelayedExchangeType, false, durable, false, false, model.Table{"x-delayed-type": typ})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func delayedMsg(body string, delay any, persistent bool) *model.Message {
	m := &model.Message{Body: []byte(body), Properties: model.Properties{Headers: model.Table{}}}
	if delay != nil {
		m.Properties.Headers["x-delay"] = delay
	}
	if persistent {
		m.Properties.DeliveryMode = 2
	}
	return m
}

func TestDelayedExchangeValidation(t *testing.T) {
	_, v := newSemanticsBroker(t)
	cases := []struct {
		args model.Table
		want string
	}{
		{model.Table{}, "Invalid argument, 'x-delayed-type' must be an existing exchange type"},
		{model.Table{"x-delayed-type": int32(5)}, "Invalid argument, 'x-delayed-type' must be an existing exchange type"},
		{model.Table{"x-delayed-type": "foo"}, "invalid exchange type 'foo'"},
		{model.Table{"x-delayed-type": DelayedExchangeType}, "Invalid argument, 'x-delayed-message' can't be used for 'x-delayed-type'"},
	}
	for _, c := range cases {
		_, err := v.DeclareExchange("dx", DelayedExchangeType, false, true, false, false, c.args)
		if err == nil || err.Code != CodePreconditionFail || err.Text != c.want {
			t.Fatalf("args %v: got %v, want 406 %q", c.args, err, c.want)
		}
	}
	declareDelayed(t, v, "dx", "direct", true)
	// Like the plugin, a redeclaration is not validated again.
	if _, err := v.DeclareExchange("dx", DelayedExchangeType, false, true, false, false, model.Table{"x-delayed-type": "foo"}); err != nil {
		t.Fatalf("redeclare: %v", err)
	}
	_, err := v.DeclareExchange("dx", "direct", false, true, false, false, nil)
	want := "inequivalent arg 'type' for exchange 'dx' in vhost '/': received 'direct' but current is ''x-delayed-message''"
	if err == nil || err.Text != want {
		t.Fatalf("type mismatch: got %v, want %q", err, want)
	}
}

func TestMessageDelay(t *testing.T) {
	cases := []struct {
		v    any
		want time.Duration
		ok   bool
	}{
		{nil, 0, false},
		{int32(500), 500 * time.Millisecond, true},
		{uint64(math.MaxUint32), math.MaxUint32 * time.Millisecond, true},
		{int64(math.MaxUint32 + 1), 0, false},
		{uint64(1 << 63), 0, false},
		{int64(0), 0, false},
		{int64(-1000), 0, false},
		{"700", 700 * time.Millisecond, true},
		{[]byte("200"), 200 * time.Millisecond, true},
		{"abc", 0, false},
		{true, 0, false},
		{float64(300), 0, false},
	}
	for _, c := range cases {
		h := model.Table{}
		if c.v != nil {
			h["x-delay"] = c.v
		}
		got, ok := messageDelay(h)
		if got != c.want || ok != c.ok {
			t.Fatalf("x-delay %#v: got %v %v, want %v %v", c.v, got, ok, c.want, c.ok)
		}
	}
}

func TestDelayedExchangeRoutesWhenDue(t *testing.T) {
	_, v := newSemanticsBroker(t)
	declareDelayed(t, v, "dx", "topic", true)
	q := mustDeclareQueue(t, v, "q", nil)
	if err := v.BindQueue("q", "dx", "a.*", nil); err != nil {
		t.Fatal(err)
	}
	for _, m := range []struct {
		body  string
		delay any
	}{{"late", int32(300)}, {"early", int32(100)}, {"now", nil}, {"zero", int32(0)}} {
		n, err := v.Publish("dx", "a.b", delayedMsg(m.body, m.delay, false))
		if err != nil {
			t.Fatal(err)
		}
		// A delayed publish routes nowhere, as with the plugin.
		if want := map[bool]int{true: 0, false: 1}[m.delay != nil && m.delay != int32(0)]; n != want {
			t.Fatalf("%s routed to %d queues, want %d", m.body, n, want)
		}
	}
	ex, _ := v.Exchange("dx")
	if got := ex.DelayedMessages(); got != 2 {
		t.Fatalf("messages_delayed = %d, want 2", got)
	}
	waitReady(t, q, 4)
	var order []string
	for i := 0; i < 4; i++ {
		e, _, _ := q.Get(true)
		order = append(order, string(e.Message.Body))
		if string(e.Message.Body) == "late" {
			if d := e.Message.Properties.Headers["x-delay"]; d != int64(-300) {
				t.Fatalf("x-delay after the delay = %#v, want -300", d)
			}
		}
	}
	if got := order[0] + "," + order[1] + "," + order[2] + "," + order[3]; got != "now,zero,early,late" {
		t.Fatalf("order %s", got)
	}
	if got := ex.DelayedMessages(); got != 0 {
		t.Fatalf("messages_delayed = %d after delivery", got)
	}
}

func TestDelayedExchangeAlternateExchange(t *testing.T) {
	_, v := newSemanticsBroker(t)
	if _, err := v.DeclareExchange("dx", DelayedExchangeType, false, true, false, false,
		model.Table{"x-delayed-type": "direct", "alternate-exchange": "amq.fanout"}); err != nil {
		t.Fatal(err)
	}
	aeq := mustDeclareQueue(t, v, "aeq", nil)
	if err := v.BindQueue("aeq", "amq.fanout", "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Publish("dx", "nobody", delayedMsg("x", int32(100), false)); err != nil {
		t.Fatal(err)
	}
	// The alternate exchange gets the publish right away and the delayed
	// copy again once it is due and still unroutable.
	waitReady(t, aeq, 2)
	first, _, _ := aeq.Get(true)
	second, _, _ := aeq.Get(true)
	if d := first.Message.Properties.Headers["x-delay"]; d != int32(100) {
		t.Fatalf("immediate copy x-delay = %#v", d)
	}
	if d := second.Message.Properties.Headers["x-delay"]; d != int64(-100) {
		t.Fatalf("delayed copy x-delay = %#v", d)
	}
}

func TestDelayedMessagesKeptByExchangeName(t *testing.T) {
	_, v := newSemanticsBroker(t)
	declareDelayed(t, v, "dx", "direct", true)
	q := mustDeclareQueue(t, v, "q", nil)
	// The delay leaves room to redeclare and bind under a loaded -race run.
	if _, err := v.Publish("dx", "k", delayedMsg("x", int32(1000), false)); err != nil {
		t.Fatal(err)
	}
	if err := v.DeleteExchange("dx", false); err != nil {
		t.Fatal(err)
	}
	declareDelayed(t, v, "dx", "direct", true)
	if err := v.BindQueue("q", "dx", "k", nil); err != nil {
		t.Fatal(err)
	}
	waitReady(t, q, 1)
}

func TestDelayedMessagesSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	declareDelayed(t, v, "dx", "direct", true)
	declareDelayed(t, v, "transient-x", "direct", false)
	if _, err := v.DeclareQueue("q", false, true, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := v.BindQueue("q", "dx", "k", nil); err != nil {
		t.Fatal(err)
	}
	for _, m := range []*model.Message{delayedMsg("persistent", int32(400), true), delayedMsg("transient", int32(400), false)} {
		if _, err := v.Publish("dx", "k", m); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := v.Publish("transient-x", "k", delayedMsg("lost", int32(400), true)); err != nil {
		t.Fatal(err)
	}
	b.Close()

	b = openTestBroker(t, dir)
	t.Cleanup(b.Close)
	v, _ = b.VHost("/")
	ex, _ := v.Exchange("dx")
	if got := ex.DelayedMessages(); got != 2 {
		t.Fatalf("messages_delayed after restart = %d, want 2", got)
	}
	q, _ := v.Queue("q")
	waitReady(t, q, 2)
	time.Sleep(50 * time.Millisecond)
	if ready, _ := q.Depth(); ready != 2 {
		t.Fatalf("ready = %d, want 2", ready)
	}
	b.Close()

	// Routed messages are not delivered again after another restart.
	b = openTestBroker(t, dir)
	t.Cleanup(b.Close)
	v, _ = b.VHost("/")
	ex, _ = v.Exchange("dx")
	if got := ex.DelayedMessages(); got != 0 {
		t.Fatalf("messages_delayed after second restart = %d, want 0", got)
	}
}
