package amqpclient

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

func directConn(t *testing.T) (*Conn, *broker.Broker) {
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
	b, err := broker.New(broker.Config{DefaultVHost: "/", NodeName: "rabbit@test"}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	srv := &amqp.Server{Broker: b}
	client, server := net.Pipe()
	go srv.ServeDirect(server, "none")
	c, err := Open(context.Background(), client, Options{VHost: "/", ClientProperties: model.Table{"connection_name": "test"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, b
}

func TestPublishConfirmConsume(t *testing.T) {
	c, b := directConn(t)
	ch, err := c.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare("q", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	confirms := make(chan uint64, 10)
	if err := ch.ConfirmSelect(func(tag uint64, multiple, ack bool) {
		if ack {
			confirms <- tag
		}
	}); err != nil {
		t.Fatal(err)
	}
	body := make([]byte, 300<<10) // several frames
	body[len(body)-1] = 'x'
	seq, err := ch.Publish("", "q", false, model.Properties{MessageID: "m1", Headers: model.Table{"h": "v"}}, body)
	if err != nil || seq != 1 {
		t.Fatal(seq, err)
	}
	select {
	case tag := <-confirms:
		if tag != 1 {
			t.Fatal(tag)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no confirm")
	}
	if n, err := ch.QueueDeclarePassive("q"); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	got := make(chan Delivery, 1)
	if err := ch.Qos(10); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.Consume("q", "", false, false, nil, func(d Delivery) { got <- d }, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-got:
		if len(d.Body) != len(body) || d.Body[len(body)-1] != 'x' || d.Properties.MessageID != "m1" || d.Properties.Headers["h"] != "v" {
			t.Fatalf("delivery %+v", d.Properties)
		}
		if err := ch.Ack(d.Tag, false); err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no delivery")
	}
	// A channel error closes the channel, not the connection.
	if _, err := ch.QueueDeclarePassive("missing"); err == nil {
		t.Fatal("passive declare of a missing queue")
	} else if e, ok := err.(*Error); !ok || e.Code != 404 {
		t.Fatalf("error %v", err)
	}
	ch2, err := c.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := ch2.QueueDeclarePassive("q"); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	var direct bool
	for _, ci := range b.Connections() {
		direct = ci.Direct && ci.Protocol == "Direct 0-9-1" && ci.Name() == ci.PID
	}
	if !direct {
		t.Fatal("the connection is not listed as direct")
	}
}

func TestParseURI(t *testing.T) {
	for raw, want := range map[string]URI{
		"amqp://":                   {Direct: true, Port: 5672, User: "guest", Password: "guest", VHost: "/"},
		"amqp://u:p@h:1234/vh":      {Host: "h", Port: 1234, User: "u", Password: "p", VHost: "vh"},
		"amqps://h":                 {Host: "h", Port: 5671, User: "guest", Password: "guest", VHost: "/"},
		"amqp://h/":                 {Host: "h", Port: 5672, User: "guest", Password: "guest", VHost: ""},
		"amqp://h/%2f?heartbeat=10": {Host: "h", Port: 5672, User: "guest", Password: "guest", VHost: "/", Heartbeat: 10},
	} {
		u, err := ParseURI(raw)
		if err != nil {
			t.Fatalf("%s: %v", raw, err)
		}
		if want.Heartbeat == 0 {
			want.Heartbeat = -1
		}
		if u.Direct != want.Direct || u.Host != want.Host || u.Port != want.Port || u.User != want.User ||
			u.Password != want.Password || u.VHost != want.VHost || u.Heartbeat != want.Heartbeat {
			t.Errorf("%s: %+v", raw, u)
		}
	}
	if _, err := ParseURI("http://x"); err == nil || err.Error() != "unexpected_uri_scheme" {
		t.Fatal(err)
	}
	if r := Redacted("amqp://guest:guest@rabbitmq:5672/vh?x=1"); r != "amqp://rabbitmq:5672/vh?x=1" {
		t.Fatal(r)
	}
}
