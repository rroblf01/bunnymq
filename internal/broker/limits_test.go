package broker

import (
	"testing"

	"github.com/rroblf01/bunnymq/internal/auth"
)

func TestVHostQueueLimit(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir)
	v, _ := b.VHost("/")
	v.SetLimit(LimitMaxQueues, 1)
	if _, err := v.DeclareQueue("q1", false, true, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareQueue("q1", false, true, false, false, nil, ""); err != nil {
		t.Fatalf("redeclaring an existing queue: %v", err)
	}
	_, err := v.DeclareQueue("q2", false, true, false, false, nil, "")
	if err == nil || !err.LimitExceeded || err.Code != CodePreconditionFail {
		t.Fatalf("second queue: %v", err)
	}
	b.Close()

	// The limit persists.
	b2 := openTestBroker(t, dir)
	defer b2.Close()
	v2, _ := b2.VHost("/")
	if l := v2.Limits(); l[LimitMaxQueues] != 1 {
		t.Fatalf("limits after restart: %v", l)
	}
	v2.SetLimit(LimitMaxQueues, -1)
	if _, err := v2.DeclareQueue("q2", false, true, false, false, nil, ""); err != nil {
		t.Fatalf("a negative limit must mean no limit: %v", err)
	}
}

func TestConnectionAndChannelLimits(t *testing.T) {
	b, v := newSemanticsBroker(t)
	v.SetLimit(LimitMaxConnections, 2)
	if err := b.Auth().SetLimit("guest", auth.LimitMaxConnections, 1); err != nil {
		t.Fatal(err)
	}
	if err := b.Auth().SetLimit("guest", auth.LimitMaxChannels, 2); err != nil {
		t.Fatal(err)
	}
	id, lerr := b.AdmitConnection(ConnectionInfo{User: "guest", VHost: "/"})
	if lerr != nil {
		t.Fatal(lerr)
	}
	if _, lerr := b.AdmitConnection(ConnectionInfo{User: "guest", VHost: "/"}); lerr == nil || !lerr.User {
		t.Fatalf("user limit: %v", lerr)
	}
	if _, lerr := b.AdmitConnection(ConnectionInfo{User: "other", VHost: "/"}); lerr != nil {
		t.Fatal(lerr)
	}
	if _, lerr := b.AdmitConnection(ConnectionInfo{User: "third", VHost: "/"}); lerr == nil || lerr.User || lerr.Limit != 2 {
		t.Fatalf("vhost limit: %v", lerr)
	}
	for i := 0; i < 2; i++ {
		if _, ok := b.AdmitChannel(id); !ok {
			t.Fatalf("channel %d refused", i)
		}
	}
	if text, ok := b.AdmitChannel(id); ok || text == "" {
		t.Fatal("third channel accepted")
	}
	b.UnregisterConnection(id)
	if _, lerr := b.AdmitConnection(ConnectionInfo{User: "guest", VHost: "/"}); lerr != nil {
		t.Fatalf("after close: %v", lerr)
	}
}
