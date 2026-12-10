package broker

import (
	"testing"
	"time"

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

// Operator policies cap user policies and queue arguments like RabbitMQ: for
// limits the lower value wins, for overflow the operator policy does.
func TestOperatorPolicy(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	if err := v.SetPolicy(Policy{Name: "user", Pattern: "^c", ApplyTo: "queues",
		Definition: model.Table{"max-length": int64(3), "message-ttl": int64(9000), "overflow": "drop-head",
			"dead-letter-exchange": "dlx"}}); err != nil {
		t.Fatal(err)
	}
	if err := v.SetOperatorPolicy(Policy{Name: "op", Pattern: "^c",
		Definition: model.Table{"max-length": int64(10), "message-ttl": int64(5000), "overflow": "reject-publish"}}); err != nil {
		t.Fatal(err)
	}
	q, err := v.DeclareQueue("c1", false, true, false, false, model.Table{"x-max-length": int32(20)}, "")
	if err != nil {
		t.Fatal(err)
	}
	info := q.Info()
	if info.Policy != "user" || info.OperatorPolicy != "op" {
		t.Fatalf("policies %q / %q", info.Policy, info.OperatorPolicy)
	}
	want := model.Table{"max-length": int64(3), "message-ttl": int64(5000), "overflow": "reject-publish", "dead-letter-exchange": "dlx"}
	if len(info.PolicyDefinition) != len(want) {
		t.Fatalf("effective definition %v, want %v", info.PolicyDefinition, want)
	}
	for k, val := range want {
		if info.PolicyDefinition[k] != val {
			t.Fatalf("effective definition %v, want %v", info.PolicyDefinition, want)
		}
	}
	if q.Opts.MaxLength != 3 || q.Opts.MessageTTL != 5*time.Second || q.Opts.Overflow != "reject-publish" {
		t.Fatalf("options %+v", q.Opts)
	}

	// Without the user policy the operator policy caps the queue argument.
	if err := v.DeletePolicy("user"); err != nil {
		t.Fatal(err)
	}
	if q.Opts.MaxLength != 10 {
		t.Fatalf("max length %d, want 10", q.Opts.MaxLength)
	}
	b.Close()

	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	if ops := v2.OperatorPolicies(); len(ops) != 1 || ops[0].Name != "op" {
		t.Fatalf("operator policies after restart: %+v", ops)
	}
	q2, _ := v2.Queue("c1")
	if q2.Opts.MaxLength != 10 || q2.Info().OperatorPolicy != "op" {
		t.Fatalf("after restart: max length %d, operator policy %q", q2.Opts.MaxLength, q2.Info().OperatorPolicy)
	}
	if err := v2.DeleteOperatorPolicy("op"); err != nil {
		t.Fatal(err)
	}
	if q2.Opts.MaxLength != 20 || q2.Info().OperatorPolicy != "" {
		t.Fatalf("operator policy not removed: %d", q2.Opts.MaxLength)
	}
}
