package federation

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/amqpclient"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

type env struct {
	m        *Manager
	b        *broker.Broker
	up, down *broker.VHost
	srv      *amqp.Server
}

func setup(t *testing.T) *env {
	t.Helper()
	dir := t.TempDir()
	au, err := auth.New(dir, []auth.SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{auth.TagAdministrator}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := broker.New(broker.Config{DefaultVHost: "/", NodeName: "rabbit@test", Federation: true}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	for _, vh := range []string{"up", "down"} {
		if err := b.DeclareVHost(vh); err != nil {
			t.Fatal(err)
		}
	}
	srv := &amqp.Server{Broker: b}
	m := &Manager{Broker: b, AMQP: srv}
	m.Register()
	up, _ := b.VHost("up")
	down, _ := b.VHost("down")
	return &env{m: m, b: b, up: up, down: down, srv: srv}
}

func (e *env) channel(t *testing.T, vhost string) *amqpclient.Channel {
	t.Helper()
	client, server := net.Pipe()
	go e.srv.ServeDirect(server, "none")
	c, err := amqpclient.Open(context.Background(), client, amqpclient.Options{VHost: vhost})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	ch, err := c.Channel()
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

func waitFor(t *testing.T, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (e *env) running(n int) func() bool {
	return func() bool {
		c := 0
		for _, s := range e.m.Status("rabbit@test", false) {
			if s["status"] == "running" {
				c++
			}
		}
		return c == n
	}
}

func TestExchangeFederation(t *testing.T) {
	e := setup(t)
	if err := e.down.SetParameter(broker.InternalActor, ComponentUpstream, "u1", json.RawMessage(`{"uri":"amqp:///up"}`)); err != nil {
		t.Fatal(err)
	}
	if err := e.down.SetPolicy(broker.Policy{Name: "p", Pattern: "^fx", ApplyTo: "exchanges",
		Definition: model.Table{PolicyUpstreamSet: "all"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.up.DeclareExchange("fx", "topic", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.down.DeclareExchange("fx", "topic", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.down.DeclareQueue("dq", false, true, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := e.down.BindQueue("dq", "fx", "a.#", nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the link to run", e.running(1))
	q := "federation: fx -> rabbit@test:down:fx"
	waitFor(t, "the upstream binding", func() bool {
		x, ok := e.up.Exchange("fx")
		if !ok {
			return false
		}
		for _, b := range x.Bindings() {
			if b.RoutingKey == "a.#" && b.Destination == q+" B" {
				return true
			}
		}
		return false
	})
	ch := e.channel(t, "up")
	if _, err := ch.Publish("fx", "a.b", false, model.Properties{}, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.Publish("fx", "z", false, model.Properties{}, []byte("unbound")); err != nil {
		t.Fatal(err)
	}
	dq, _ := e.down.Queue("dq")
	waitFor(t, "the message downstream", func() bool { r, _ := dq.Depth(); return r == 1 })

	// Removing the policy stops the link and deletes its upstream queue.
	if err := e.down.DeletePolicy("p"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the link to stop", func() bool { return len(e.m.Status("rabbit@test", false)) == 0 })
	waitFor(t, "the upstream queue to go", func() bool { _, ok := e.up.Queue(q); return !ok })
}

func TestQueueFederation(t *testing.T) {
	e := setup(t)
	if err := e.down.SetParameter(broker.InternalActor, ComponentUpstream, "u1", json.RawMessage(`{"uri":"amqp:///up"}`)); err != nil {
		t.Fatal(err)
	}
	if err := e.down.SetPolicy(broker.Policy{Name: "p", Pattern: "^fq", ApplyTo: "queues",
		Definition: model.Table{PolicyUpstream: "u1"}}); err != nil {
		t.Fatal(err)
	}
	for _, v := range []*broker.VHost{e.up, e.down} {
		if _, err := v.DeclareQueue("fq", false, true, false, false, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the link to run", e.running(1))
	up := e.channel(t, "up")
	for i := 0; i < 3; i++ {
		if _, err := up.Publish("", "fq", false, model.Properties{}, []byte("m")); err != nil {
			t.Fatal(err)
		}
	}
	// Without a downstream consumer, the messages stay upstream.
	time.Sleep(200 * time.Millisecond)
	uq, _ := e.up.Queue("fq")
	if r, _ := uq.Depth(); r != 3 {
		t.Fatalf("upstream has %d messages, want 3", r)
	}
	down := e.channel(t, "down")
	got := make(chan model.Table, 3)
	if _, err := down.Consume("fq", "c", true, false, nil, func(d amqpclient.Delivery) { got <- d.Properties.Headers }, nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		select {
		case h := <-got:
			if _, ok := h["x-received-from"].([]any); !ok {
				t.Fatalf("headers = %v, want x-received-from", h)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("got %d messages, want 3", i)
		}
	}
}

func TestValidation(t *testing.T) {
	e := setup(t)
	err := e.down.SetParameter("guest", ComponentUpstream, "u0", json.RawMessage(`{"max-hops":0.5,"zz":1}`))
	var ve *broker.ValidationError
	if err == nil || !errors.As(err, &ve) {
		t.Fatalf("err = %v", err)
	}
	want := "Validation failed\n\nUnrecognised terms [{<<\"zz\">>,1}] in u0\nmax-hops should be an integer between 0 and 32767, actually was 0.5\nKey \"uri\" not found in u0\n"
	if ve.Error() != want {
		t.Fatalf("error = %q, want %q", ve.Error(), want)
	}
	if r := ValidatePolicy(model.Table{PolicyUpstream: "a", PolicyUpstreamSet: "b"}); r == "" {
		t.Fatal("two federation keys accepted")
	}
}
