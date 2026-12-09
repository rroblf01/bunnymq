package broker

import (
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

func counts(e model.Entry) (any, any) {
	h := e.Message.Properties.Headers
	return h["x-delivery-count"], h["x-acquired-count"]
}

// Quorum queues count returns like RabbitMQ 4.3: every return increments
// x-acquired-count, only failed ones (reject with requeue, channel closed)
// increment x-delivery-count, and the delivery limit applies to the latter.
func TestQuorumDeliveryCounts(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q := mustDeclareQueue(t, v, "qq", model.Table{"x-queue-type": "quorum", "x-delivery-limit": int32(1)})
	if _, err := v.Publish("", "qq", &model.Message{RoutingKey: "qq", Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	want := []struct {
		delivery, acquired any
		settle             func(id uint64)
	}{
		{nil, nil, func(id uint64) { q.Release(nil, id) }},
		{nil, int64(1), func(id uint64) { q.Reject(nil, id, true) }},
		{int64(1), int64(2), func(id uint64) { q.Requeue(nil, id) }},
	}
	for i, w := range want {
		e, _, ok := q.Get(false)
		if !ok {
			t.Fatalf("delivery %d: queue empty", i)
		}
		if d, a := counts(e); d != w.delivery || a != w.acquired {
			t.Fatalf("delivery %d: x-delivery-count=%v x-acquired-count=%v, want %v %v", i, d, a, w.delivery, w.acquired)
		}
		if !e.Redelivered && i > 0 {
			t.Fatalf("delivery %d not redelivered", i)
		}
		w.settle(e.ID)
	}
	// The second failed return exceeded the limit of 1.
	if ready, unacked := q.Depth(); ready != 0 || unacked != 0 {
		t.Fatalf("message survived its delivery limit: ready=%d unacked=%d", ready, unacked)
	}
}

func TestDeliveryLimitDeadLetters(t *testing.T) {
	_, v := newSemanticsBroker(t)
	dlq := mustDeclareQueue(t, v, "dlq", nil)
	q := mustDeclareQueue(t, v, "qq", model.Table{
		"x-queue-type": "quorum", "x-delivery-limit": int32(0),
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "dlq",
	})
	if _, err := v.Publish("", "qq", &model.Message{RoutingKey: "qq", Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	e, _, _ := q.Get(false)
	q.Reject(nil, e.ID, true)
	waitReady(t, dlq, 1)
	dead, _, _ := dlq.Get(true)
	h := dead.Message.Properties.Headers
	if h["x-first-death-reason"] != "delivery_limit" || !dead.Redelivered {
		t.Fatalf("dead-lettered: reason %v redelivered %v", h["x-first-death-reason"], dead.Redelivered)
	}
	if _, ok := h["x-delivery-count"]; ok {
		t.Fatal("x-delivery-count leaked into the dead-lettered message")
	}
}

func TestDeliveryLimitResolution(t *testing.T) {
	for _, c := range []struct {
		arg, policy any
		want        int
	}{
		{nil, nil, 20}, {int32(5), nil, 5}, {int32(-1), nil, -1}, {"abc", nil, 20},
		{int32(5), int32(1), 1}, {int32(-1), int32(1), 1}, {nil, int32(-1), -1}, {int32(1), int32(5), 1},
	} {
		args, def := model.Table{"x-queue-type": "quorum"}, model.Table{}
		if c.arg != nil {
			args["x-delivery-limit"] = c.arg
		}
		if c.policy != nil {
			def["x-delivery-limit"] = c.policy
		}
		if got := parseQueueOptions(mergePolicyArgs(args, def)).DeliveryLimit; got != c.want {
			t.Errorf("arg %v policy %v: limit %d, want %d", c.arg, c.policy, got, c.want)
		}
	}
	if got := parseQueueOptions(model.Table{}).DeliveryLimit; got != -1 {
		t.Errorf("classic queue limit %d", got)
	}
}

func TestClassicQueueRefusesDeliveryLimit(t *testing.T) {
	_, v := newSemanticsBroker(t)
	if _, err := v.DeclareQueue("c", false, false, false, false, model.Table{"x-delivery-limit": int32(3)}, ""); err == nil {
		t.Fatal("classic queue accepted x-delivery-limit")
	}
	for _, val := range []any{int32(-2), "abc"} {
		if _, err := v.DeclareQueue("q", false, false, false, false, model.Table{"x-queue-type": "quorum", "x-delivery-limit": val}, ""); err != nil {
			t.Fatalf("quorum queue refused x-delivery-limit %v: %v", val, err)
		}
		_ = v.DeleteQueue("q", false, false)
	}
}
