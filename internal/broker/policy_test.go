package broker

import (
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

func TestQueuePolicy(t *testing.T) {
	b := openTestBroker(t, t.TempDir())
	defer b.Close()
	v, _ := b.VHost("/")
	if err := v.SetPolicy(Policy{
		Name: "limit", Pattern: "^app\\.", ApplyTo: "queues", Priority: 1,
		Definition: model.Table{"max-length": int64(2), "message-ttl": int64(60000)},
	}); err != nil {
		t.Fatal(err)
	}
	q, err := v.DeclareQueue("app.orders", false, false, false, false, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if q.Opts.MaxLength != 2 {
		t.Fatalf("max length=%d", q.Opts.MaxLength)
	}
	for i := 0; i < 3; i++ {
		if _, err := v.Publish("", "app.orders", &model.Message{Body: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	if ready, _ := q.Depth(); ready != 2 {
		t.Fatalf("ready=%d, want 2", ready)
	}
	if err := v.DeletePolicy("limit"); err != nil {
		t.Fatal(err)
	}
	if q.Opts.MaxLength != 0 {
		t.Fatalf("policy was not removed: %d", q.Opts.MaxLength)
	}
}

func TestPolicyDoesNotAffectUnmatchedQueue(t *testing.T) {
	b := openTestBroker(t, t.TempDir())
	defer b.Close()
	v, _ := b.VHost("/")
	if err := v.SetPolicy(Policy{
		Name: "limit", Pattern: "^app\\.", ApplyTo: "queues",
		Definition: model.Table{"max-length": int64(1)},
	}); err != nil {
		t.Fatal(err)
	}
	q, err := v.DeclareQueue("other", false, false, false, false, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if q.Opts.MaxLength != 0 {
		t.Fatalf("unexpected max length %d", q.Opts.MaxLength)
	}
}
