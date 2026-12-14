package shovel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/amqpclient"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

func setup(t *testing.T) (*Manager, *broker.VHost, *amqpclient.Channel) {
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
	m := &Manager{Broker: b, AMQP: srv}
	m.Register()
	client, server := net.Pipe()
	go srv.ServeDirect(server, "none")
	c, err := amqpclient.Open(context.Background(), client, amqpclient.Options{VHost: "/"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	ch, err := c.Channel()
	if err != nil {
		t.Fatal(err)
	}
	v, _ := b.VHost("/")
	return m, v, ch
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

func TestValidation(t *testing.T) {
	_, v, _ := setup(t)
	err := v.SetParameter("guest", Component, "s0", json.RawMessage(`{"src-uri":"http://x","src-queue":"a","dest-uri":"amqp://","zzz":1}`))
	var ve *broker.ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("err = %v, want a validation error", err)
	}
	want := "Validation failed\n\nUnrecognised terms [{<<\"zzz\">>,1}] in s0\n\"http://x\" not a valid URI: unexpected_uri_scheme\n"
	if ve.Error() != want {
		t.Fatalf("error = %q, want %q", ve.Error(), want)
	}
	if _, ok := v.Parameter(Component, "s0"); ok {
		t.Fatal("a refused parameter was stored")
	}
}

func TestMoveAndDeleteAfter(t *testing.T) {
	m, v, ch := setup(t)
	if _, err := ch.QueueDeclare("src", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := ch.Publish("", "src", false, model.Properties{Headers: model.Table{"i": int32(i)}}, []byte("m")); err != nil {
			t.Fatal(err)
		}
	}
	def := `{"src-uri":"amqp://","src-queue":"src","dest-uri":"amqp://","dest-queue":"dst",` +
		`"src-delete-after":"queue-length","dest-add-forward-headers":true}`
	if err := v.SetParameter("guest", Component, "s1", json.RawMessage(def)); err != nil {
		t.Fatal(err)
	}
	// The shovel moves the 3 messages, then clears its own parameter.
	waitFor(t, "the shovel to finish", func() bool {
		_, ok := v.Parameter(Component, "s1")
		return !ok && !m.Exists("/", "s1")
	})
	n, err := ch.QueueDeclarePassive("dst")
	if err != nil || n != 3 {
		t.Fatalf("dst has %d messages (%v), want 3", n, err)
	}
	got := make(chan model.Table, 3)
	if _, err := ch.Consume("dst", "c", true, false, nil, func(d amqpclient.Delivery) { got <- d.Properties.Headers }, nil); err != nil {
		t.Fatal(err)
	}
	h := <-got
	sh, ok := h["x-shovelled"].([]any)
	if !ok || len(sh) != 1 || !strings.Contains(fmt.Sprint(sh[0]), "shovel-name:s1") {
		t.Fatalf("headers = %v, want an x-shovelled entry for s1", h)
	}
}

func TestStatusAndRestart(t *testing.T) {
	m, v, _ := setup(t)
	def := `{"src-uri":"amqp://","src-exchange":"amq.topic","src-exchange-key":"#","dest-uri":"amqp://","dest-exchange":"amq.direct"}`
	if err := v.SetParameter("guest", Component, "s2", json.RawMessage(def)); err != nil {
		t.Fatal(err)
	}
	state := func() any {
		for _, s := range m.Status("rabbit@test") {
			if s["name"] == "s2" {
				return s["state"]
			}
		}
		return nil
	}
	waitFor(t, "the shovel to run", func() bool { return state() == "running" })
	if !m.Restart("/", "s2") || m.Restart("/", "zz") {
		t.Fatal("restart should find s2 and only s2")
	}
	waitFor(t, "the shovel to run again", func() bool { return state() == "running" })
	if !v.ClearParameter("guest", Component, "s2") {
		t.Fatal("clear failed")
	}
	waitFor(t, "the shovel to stop", func() bool { return state() == nil })
}
