package broker

import (
	"testing"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

func openTestBroker(t *testing.T, dir string) *Broker {
	t.Helper()
	au, err := auth.New(dir, []auth.SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{auth.TagAdministrator}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(Config{DefaultVHost: "/", SyncWrites: true}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDurableQueueRecovery(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	q, err := v.DeclareQueue("durable", false, true, false, false, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	msg := &model.Message{
		RoutingKey: "durable",
		Properties: model.Properties{DeliveryMode: 2, ContentType: "text/plain", Headers: model.Table{"k": "v"}},
		Body:       []byte("persisted"),
	}
	if _, err := v.Publish("", "durable", msg); err != nil {
		t.Fatal(err)
	}
	if ready, _ := q.Depth(); ready != 1 {
		t.Fatalf("ready=%d", ready)
	}
	b.Close()

	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	q2, ok := v2.Queue("durable")
	if !ok {
		t.Fatal("durable queue missing after restart")
	}
	ready, unacked := q2.Depth()
	if ready != 1 || unacked != 0 {
		t.Fatalf("after restart ready=%d unacked=%d", ready, unacked)
	}
	e, _, ok := q2.Get(false)
	if !ok {
		t.Fatal("missing message")
	}
	if string(e.Message.Body) != "persisted" {
		t.Fatalf("body=%q", e.Message.Body)
	}
	if e.Message.Properties.Headers["k"] != "v" {
		t.Fatalf("headers=%#v", e.Message.Properties.Headers)
	}
	if !q2.Ack(nil, e.ID) {
		t.Fatal("ack failed")
	}
	b2.Close()

	b3 := openTestBroker(t, dir)
	defer b3.Close()
	v3, _ := b3.VHost("/")
	q3, _ := v3.Queue("durable")
	if ready, unacked := q3.Depth(); ready != 0 || unacked != 0 {
		t.Fatalf("after ack restart ready=%d unacked=%d", ready, unacked)
	}
}

func TestDeleteQueueRemovesLog(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	if _, err := v.DeclareQueue("gone", false, true, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := v.DeleteQueue("gone", false, false); err != nil {
		t.Fatal(err)
	}
	b.Close()
	b2 := openTestBroker(t, dir)
	defer b2.Close()
	if _, ok := b2.VHost("/"); !ok {
		t.Fatal("vhost missing")
	}
	v2, _ := b2.VHost("/")
	if _, ok := v2.Queue("gone"); ok {
		t.Fatal("queue should have been deleted")
	}
}

// TestRedeclareAfterRestart checks that integer arguments keep their type
// across a restart: clients redeclare their queues on every start with the
// same arguments, which must stay equivalent, and headers bindings must keep
// matching integer header values.
func TestRedeclareAfterRestart(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	args := model.Table{"x-max-length": int32(100), "x-message-ttl": int64(60000), "x-overflow": "reject-publish"}
	if _, err := v.DeclareQueue("q", false, true, false, false, args, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareExchange("h", "headers", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := v.BindQueue("q", "h", "", model.Table{"x-match": "all", "n": int32(7)}); err != nil {
		t.Fatal(err)
	}
	b.Close()

	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	if _, err := v2.DeclareQueue("q", false, true, false, false, args, ""); err != nil {
		t.Fatalf("redeclare after restart: %v", err)
	}
	n, err := v2.Publish("h", "", &model.Message{Properties: model.Properties{Headers: model.Table{"n": int32(7)}}, Body: []byte("x")})
	if err != nil || n != 1 {
		t.Fatalf("headers routing after restart: routed=%d err=%v", n, err)
	}
	if err := v2.UnbindQueue("q", "h", "", model.Table{"x-match": "all", "n": int32(7)}); err != nil {
		t.Fatalf("unbind after restart: %v", err)
	}
}
