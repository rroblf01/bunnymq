package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/raft"
)

// fakeCluster applies every command on every broker, in one order, as a
// replicated log would.
type fakeCluster struct {
	mu      sync.Mutex
	brokers []*Broker
	t       *testing.T
	// The Raft groups of quorum queues, run for real, and the network
	// that cuts them off (see quorum_test.go).
	gmu      sync.Mutex
	net      *fakeNet
	groups   map[string]map[string]*raft.Group
	storages map[string]*raft.Storage
}

type fakeReplicator struct {
	self string
	c    *fakeCluster
}

func (r fakeReplicator) Self() string { return r.self }

func (r fakeReplicator) Propose(_ context.Context, cmd []byte) ([]byte, error) {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	var out []byte
	for i, b := range r.c.brokers {
		res := b.ApplyCommand(cmd)
		if i == 0 {
			out = res
		}
	}
	return out, nil
}

func newFakeCluster(t *testing.T, n int) (*fakeCluster, []*Broker) {
	c := &fakeCluster{t: t}
	for i := 0; i < n; i++ {
		b := openTestBroker(t, t.TempDir())
		t.Cleanup(b.Close)
		b.SetReplicator(fakeReplicator{self: fmt.Sprintf("rabbit@n%d", i), c: c})
		c.brokers = append(c.brokers, b)
	}
	// The nodes join the first one, taking its state.
	data, err := c.brokers[0].StateMachine().Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range c.brokers[1:] {
		if err := b.StateMachine().Restore(&raft.Snapshot{Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	return c, c.brokers
}

// image returns a broker's cluster image after a round trip through its
// encoding, so that two images compare equal when their states are.
func image(t *testing.T, b *Broker) clusterState {
	t.Helper()
	data, err := b.StateMachine().Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var st clusterState
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func sameImage(t *testing.T, what string, a, b *Broker) {
	t.Helper()
	x, y := image(t, a), image(t, b)
	if !reflect.DeepEqual(x, y) {
		xj, _ := json.Marshal(x)
		yj, _ := json.Marshal(y)
		t.Fatalf("%s: images differ\n%s\n%s", what, xj, yj)
	}
}

func populate(t *testing.T, b *Broker) {
	t.Helper()
	if err := b.DeclareVHost("other"); err != nil {
		t.Fatal(err)
	}
	v, _ := b.VHost("/")
	if _, err := v.DeclareExchange("x", "topic", false, true, false, false, model.Table{"alternate-exchange": "ae", "n": int32(7)}); err != nil {
		t.Fatal(err)
	}
	if _, err := v.DeclareExchange("ad", "fanout", false, false, true, false, nil); err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		name      string
		durable   bool
		exclusive bool
	}{{"durable", true, false}, {"transient", false, false}, {"mine", false, true}} {
		if _, err := v.DeclareQueue(q.name, false, q.durable, q.exclusive, false, model.Table{"x-max-length": int64(10)}, "conn-1"); err != nil {
			t.Fatal(err)
		}
	}
	if err := v.BindQueue("durable", "x", "a.#", model.Table{"k": int8(1)}); err != nil {
		t.Fatal(err)
	}
	if err := v.BindQueue("transient", "ad", "", nil); err != nil {
		t.Fatal(err)
	}
	if err := v.BindExchange("ad", "x", "b", nil); err != nil {
		t.Fatal(err)
	}
	if err := v.SetPolicy(Policy{Name: "p", Pattern: "^d", ApplyTo: "queues", Definition: model.Table{"max-length": int64(5)}}); err != nil {
		t.Fatal(err)
	}
	if err := v.SetLimits(map[string]int64{LimitMaxQueues: 100}); err != nil {
		t.Fatal(err)
	}
	if err := v.SetMetadata(VHostMetadata{Description: "root"}); err != nil {
		t.Fatal(err)
	}
	if err := b.SetClusterName("cluster-x"); err != nil {
		t.Fatal(err)
	}
	if err := b.Auth().Add("alice", "secret", []string{"management"}, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Auth().SetPermission("alice", auth.Permission{VHost: "other", Configure: ".*", Write: ".*", Read: "^a"}); err != nil {
		t.Fatal(err)
	}
}

func TestCommandsReplicate(t *testing.T) {
	_, bs := newFakeCluster(t, 3)
	populate(t, bs[1])
	sameImage(t, "n0/n1", bs[0], bs[1])
	sameImage(t, "n2/n1", bs[2], bs[1])

	v, _ := bs[0].VHost("/")
	q, ok := v.Queue("durable")
	if !ok || q.Home != "rabbit@n1" {
		t.Fatalf("queue home: %v %q", ok, q.Home)
	}
	// Only the originating node counts what it did.
	if n := bs[1].Stats().QueuesCreated.Load(); n != 3 {
		t.Fatalf("origin created %d queues", n)
	}
	if n := bs[0].Stats().QueuesCreated.Load(); n != 0 {
		t.Fatalf("replica counted %d queues", n)
	}
	// Errors come back to the origin.
	if _, err := v.DeclareQueue("durable", false, false, false, false, nil, ""); err == nil || err.Code != CodePreconditionFail {
		t.Fatalf("redeclare: %v", err)
	}
	if err := bs[2].Auth().SetPermission("nobody", auth.Permission{VHost: "/"}); err == nil {
		t.Fatal("permission for a missing user")
	}
	if _, err := bs[2].Auth().SetTopicPermission("nobody", auth.TopicPermission{VHost: "/"}); err != auth.ErrUserNotFound {
		t.Fatalf("topic permission: %v", err)
	}

	// Deleting cascades the same way everywhere: the auto-delete exchange
	// goes with its last binding.
	if err := v.DeleteQueue("transient", false, false); err != nil {
		t.Fatal(err)
	}
	for i, b := range bs {
		bv, _ := b.VHost("/")
		if _, ok := bv.Exchange("ad"); ok {
			t.Fatalf("n%d kept the auto-delete exchange", i)
		}
	}
	if err := bs[2].DeleteVHost("other"); err != nil {
		t.Fatal(err)
	}
	sameImage(t, "after deletes", bs[0], bs[2])
	if u, _ := bs[0].Auth().Get("alice"); len(u.Permissions) != 0 {
		t.Fatalf("permissions of a deleted vhost: %v", u.Permissions)
	}
}

func TestImageRestoreDiffs(t *testing.T) {
	_, bs := newFakeCluster(t, 1)
	src := bs[0]
	populate(t, src)

	// A node with state of its own takes the cluster's.
	dst := openTestBroker(t, t.TempDir())
	defer dst.Close()
	dv, _ := dst.VHost("/")
	if _, err := dv.DeclareQueue("local", false, true, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := dst.DeclareVHost("gone"); err != nil {
		t.Fatal(err)
	}
	restore := func() {
		t.Helper()
		data, err := src.StateMachine().Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if err := dst.StateMachine().Restore(&raft.Snapshot{Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	restore()
	sameImage(t, "restored", src, dst)
	if _, err := dv.Publish("", "durable", &model.Message{Body: []byte("kept")}); err != nil {
		t.Fatal(err)
	}

	sv, _ := src.VHost("/")
	if err := sv.DeleteQueue("mine", false, false); err != nil {
		t.Fatal(err)
	}
	if err := sv.UnbindQueue("durable", "x", "a.#", model.Table{"k": int8(1)}); err != nil {
		t.Fatal(err)
	}
	if err := sv.DeletePolicy("p"); err != nil {
		t.Fatal(err)
	}
	if err := src.Auth().Delete("alice"); err != nil {
		t.Fatal(err)
	}
	restore()
	sameImage(t, "restored again", src, dst)
	// A queue both have keeps its messages.
	q, _ := dv.Queue("durable")
	if ready, _ := q.Depth(); ready != 1 {
		t.Fatalf("restored queue has %d messages", ready)
	}
}
