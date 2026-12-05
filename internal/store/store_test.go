package store

import (
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

func entry(id uint64, body string) model.Entry {
	return model.Entry{
		ID:       id,
		Enqueued: time.Now(),
		Message: &model.Message{
			Exchange: "amq.topic", RoutingKey: "k",
			Properties: model.Properties{DeliveryMode: 2, Headers: model.Table{"x": "y"}},
			Body:       []byte(body),
		},
	}
}

func TestQueueLogRecoveryAndAck(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	log, entries, err := s.OpenQueue("/", "q", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected empty log, got %d", len(entries))
	}
	for i := uint64(1); i <= 3; i++ {
		if err := log.Append(entry(i, "body")); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Ack(2); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	log2, entries2, err := s.OpenQueue("/", "q", false)
	if err != nil {
		t.Fatal(err)
	}
	defer log2.Close()
	if len(entries2) != 2 {
		t.Fatalf("expected 2 live entries, got %d", len(entries2))
	}
	if entries2[0].ID != 1 || entries2[1].ID != 3 {
		t.Fatalf("unexpected entries %#v", entries2)
	}
	if string(entries2[0].Message.Body) != "body" {
		t.Fatalf("body=%q", entries2[0].Message.Body)
	}
	if entries2[0].Message.Properties.Headers["x"] != "y" {
		t.Fatalf("headers=%#v", entries2[0].Message.Properties.Headers)
	}
}

func TestQueueLogCompact(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	log, _, err := s.OpenQueue("/", "q", false)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 5; i++ {
		if err := log.Append(entry(i, "body")); err != nil {
			t.Fatal(err)
		}
	}
	live := []model.Entry{entry(2, "body"), entry(4, "body")}
	if err := log.Compact(live); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	_, entries, err := s.OpenQueue("/", "q", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].ID != 2 || entries[1].ID != 4 {
		t.Fatalf("unexpected entries %#v", entries)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	in := map[string]any{"name": "test", "n": float64(3)}
	if err := s.SaveJSON("meta.json", in); err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := s.LoadJSON("meta.json", &out); err != nil {
		t.Fatal(err)
	}
	if out["name"] != "test" {
		t.Fatalf("out=%#v", out)
	}
}
