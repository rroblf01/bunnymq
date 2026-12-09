package broker

import (
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

func TestRetainedMessagesPersist(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	exact := func(topic string) func(string) bool { return func(s string) bool { return s == topic } }
	msg := func(body string) *model.Message {
		return &model.Message{Body: []byte(body), Properties: model.Properties{ContentType: "text/plain"}, MQTT: &model.MQTT{Props: []byte{1, 1}, Expiry: -1}}
	}
	if err := v.SetRetained("a/b", msg("one"), 1, time.Time{}); err != nil {
		t.Fatal(err)
	}
	v.SetRetained("a/b", msg("two"), 0, time.Time{}) // replaces
	v.SetRetained("c", msg("gone"), 1, time.Time{})
	v.SetRetained("c", &model.Message{}, 1, time.Time{}) // an empty body clears
	v.SetRetained("short", msg("expires"), 1, time.Now().Add(50*time.Millisecond))
	if got := v.RetainedMessages(exact("a/b")); len(got) != 1 || string(got[0].Message.Body) != "two" || got[0].QoS != 0 {
		t.Fatalf("retained %+v", got)
	}
	b.Close()
	time.Sleep(60 * time.Millisecond)

	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	got := v2.RetainedMessages(func(string) bool { return true })
	if len(got) != 1 || got[0].Topic != "a/b" || string(got[0].Message.Body) != "two" || got[0].QoS != 0 ||
		got[0].Message.Properties.ContentType != "text/plain" || got[0].Message.MQTT == nil || len(got[0].Message.MQTT.Props) != 2 {
		t.Fatalf("after restart %+v", got)
	}
	if _, ok := got[0].Message.Properties.Headers[retainedTopicHeader]; ok {
		t.Fatal("internal header leaked")
	}
	// Deleting the vhost deletes its retained messages.
	if err := b2.DeclareVHost("tmp"); err != nil {
		t.Fatal(err)
	}
	vt, _ := b2.VHost("tmp")
	vt.SetRetained("x", msg("x"), 1, time.Time{})
	if err := b2.DeleteVHost("tmp"); err != nil {
		t.Fatal(err)
	}
	if b2.store.HasQueue("tmp", retainedLogName) {
		t.Fatal("retained store of a deleted vhost left on disk")
	}
}
