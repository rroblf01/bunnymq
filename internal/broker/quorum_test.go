package broker

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/cluster"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/raft"
)

// The fake cluster runs the Raft groups of quorum queues for real, over
// the fake network.

func (r fakeReplicator) StartGroup(spec cluster.GroupSpec) (*raft.Group, error) {
	return r.c.startGroup(r.self, spec)
}

func (r fakeReplicator) StopGroup(id string, remove bool) { r.c.stopGroup(r.self, id, remove) }

func (r fakeReplicator) Running() []string {
	var out []string
	for i := range r.c.brokers {
		node := fmt.Sprintf("rabbit@n%d", i)
		if r.c.linked(r.self, node) {
			out = append(out, node)
		}
	}
	return out
}

func (c *fakeCluster) linked(a, b string) bool {
	c.gmu.Lock()
	net := c.net
	c.gmu.Unlock()
	return net == nil || net.linked(a, b)
}

func (c *fakeCluster) startGroup(node string, spec cluster.GroupSpec) (*raft.Group, error) {
	c.gmu.Lock()
	defer c.gmu.Unlock()
	if c.groups == nil {
		c.groups, c.storages = map[string]map[string]*raft.Group{}, map[string]*raft.Storage{}
	}
	if g := c.groups[node][spec.ID]; g != nil {
		return g, nil
	}
	st := c.storages[node]
	if st == nil {
		var err error
		if st, err = raft.OpenStorage(filepath.Join(c.t.TempDir(), "raft"), false); err != nil {
			return nil, err
		}
		c.storages[node] = st
		c.t.Cleanup(func() {
			c.gmu.Lock()
			groups := c.groups[node]
			c.groups[node] = nil
			c.gmu.Unlock()
			for _, g := range groups {
				g.Stop()
				<-g.Done()
			}
			st.Close()
		})
	}
	var boot *raft.Membership
	if len(spec.Members) > 0 {
		boot = &raft.Membership{Voters: spec.Members}
	}
	g, err := raft.StartGroup(raft.GroupConfig{Group: spec.ID, Member: node, Storage: st,
		StateMachine: spec.StateMachine, Tick: 10 * time.Millisecond, Bootstrap: boot,
		SnapshotAfter: spec.SnapshotAfter, OnStatus: spec.OnStatus,
		Send: func(group string, msgs []raft.Message) {
			for _, m := range msgs {
				if !c.linked(node, m.To) {
					continue
				}
				c.gmu.Lock()
				to := c.groups[m.To][group]
				c.gmu.Unlock()
				if to != nil {
					to.Step(m)
				}
			}
		}})
	if err != nil {
		return nil, err
	}
	if c.groups[node] == nil {
		c.groups[node] = map[string]*raft.Group{}
	}
	c.groups[node][spec.ID] = g
	return g, nil
}

func (c *fakeCluster) stopGroup(node, id string, remove bool) {
	c.gmu.Lock()
	g := c.groups[node][id]
	delete(c.groups[node], id)
	st := c.storages[node]
	c.gmu.Unlock()
	if g != nil {
		g.Stop()
		<-g.Done()
	}
	if remove && st != nil {
		_ = st.Delete(id)
	}
}

func quorumArgs() model.Table { return model.Table{"x-queue-type": "quorum"} }

func publishConfirmed(t *testing.T, b *Broker, queue, body string) {
	t.Helper()
	v, _ := b.VHost("/")
	done := make(chan bool, 1)
	var rejected atomic.Bool
	res, err := v.PublishConfirmed("", queue, &model.Message{RoutingKey: queue, Body: []byte(body)},
		func() { done <- !rejected.Load() }, func() { rejected.Store(true) })
	if err != nil || res.Routed == 0 || res.Rejected != 0 {
		t.Fatalf("publish %q: %v %+v", body, err, res)
	}
	select {
	case ok := <-done:
		if !ok {
			t.Fatalf("publish %q rejected", body)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("publish %q not confirmed", body)
	}
}

func machineLen(q *Queue) int {
	if q.qq == nil || q.qq.sm == nil {
		return -1
	}
	q.qq.sm.mu.Lock()
	defer q.qq.sm.mu.Unlock()
	return len(q.qq.sm.msgs)
}

func TestQuorumQueueReplicates(t *testing.T) {
	_, bs := newLinkedCluster(t, 3)
	v0, _ := bs[0].VHost("/")
	q0, err := v0.DeclareQueue("qq", false, true, false, false, quorumArgs(), "")
	if err != nil {
		t.Fatal(err)
	}
	if q0.qq == nil || len(q0.qq.members) != 3 {
		t.Fatalf("not a replicated quorum queue: %+v", q0.qq)
	}
	eventually(t, "n0 leads", func() bool { return q0.qq.engineQueue() != nil })

	// Published on another node, the messages are on every member.
	for i := range 3 {
		publishConfirmed(t, bs[1], "qq", fmt.Sprintf("m%d", i))
	}
	for i, b := range bs {
		v, _ := b.VHost("/")
		q, _ := v.Queue("qq")
		eventually(t, fmt.Sprintf("n%d has the messages", i), func() bool { return machineLen(q) == 3 })
	}

	// Consumed on a third node and acknowledged, they leave every member.
	v2, _ := bs[2].VHost("/")
	q2, _ := v2.Queue("qq")
	sink := newTestSink()
	c := &Consumer{Tag: "c", Queue: q2, Sink: sink}
	c.Ready.Store(true)
	if err := q2.AddConsumer(c); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		e := sink.next(t)
		if string(e.Message.Body) != fmt.Sprintf("m%d", i) {
			t.Fatalf("delivery %d: %q", i, e.Message.Body)
		}
		q2.Ack(c, e.ID)
	}
	for i, b := range bs {
		v, _ := b.VHost("/")
		q, _ := v.Queue("qq")
		eventually(t, fmt.Sprintf("n%d settled", i), func() bool { return machineLen(q) == 0 })
	}
	if r, u := q2.Depth(); r != 0 || u != 0 {
		eventually(t, "empty", func() bool { r, u := q2.Depth(); return r == 0 && u == 0 })
	}

	// Deleted, it is gone from every node.
	if err := v0.DeleteQueue("qq", false, false); err != nil {
		t.Fatal(err)
	}
	for _, b := range bs {
		v, _ := b.VHost("/")
		if _, ok := v.Queue("qq"); ok {
			t.Fatal("queue left behind")
		}
	}
}

func TestQuorumQueueFailover(t *testing.T) {
	net, bs := newLinkedCluster(t, 3)
	v0, _ := bs[0].VHost("/")
	q0, err := v0.DeclareQueue("qq", false, true, false, false, quorumArgs(), "")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "n0 leads", func() bool { return q0.qq.engineQueue() != nil })
	for i := range 5 {
		publishConfirmed(t, bs[1], "qq", fmt.Sprintf("m%d", i))
	}

	// A consumer on n1 holds the first message unacknowledged.
	v1, _ := bs[1].VHost("/")
	q1, _ := v1.Queue("qq")
	sink := newTestSink()
	c := &Consumer{Tag: "c", Queue: q1, Sink: sink, Prefetch: 1}
	c.Ready.Store(true)
	if err := q1.AddConsumer(c); err != nil {
		t.Fatal(err)
	}
	first := sink.next(t)
	if string(first.Message.Body) != "m0" {
		t.Fatalf("first delivery %q", first.Message.Body)
	}
	// The delivery is in the replicated state.
	v2, _ := bs[2].VHost("/")
	q2, _ := v2.Queue("qq")
	eventually(t, "the delivery replicated", func() bool {
		q2.qq.sm.mu.Lock()
		defer q2.qq.sm.mu.Unlock()
		for _, e := range q2.qq.sm.msgs {
			if string(e.Message.Body) == "m0" {
				return e.Redelivered
			}
		}
		return false
	})

	// The leader's node is lost: another member leads, the consumer is not
	// cancelled and gets the message again, then the rest.
	net.cut("rabbit@n0")
	eventually(t, "a new leader", func() bool { return q1.qq.target() != nil && q1.qq.leaderNode() != "rabbit@n0" })
	select {
	case tag := <-sink.cancelled:
		t.Fatalf("consumer %s cancelled", tag)
	default:
	}
	again := sink.next(t)
	if string(again.Message.Body) != "m0" || !again.Redelivered {
		t.Fatalf("after failover: %q redelivered=%v", again.Message.Body, again.Redelivered)
	}
	q1.Ack(c, again.ID)
	for i := 1; i < 5; i++ {
		e := sink.next(t)
		if string(e.Message.Body) != fmt.Sprintf("m%d", i) || e.Redelivered {
			t.Fatalf("delivery %d: %q redelivered=%v", i, e.Message.Body, e.Redelivered)
		}
		q1.Ack(c, e.ID)
	}

	// Publishing goes on with two members of three.
	publishConfirmed(t, bs[2], "qq", "after")
	e := sink.next(t)
	if string(e.Message.Body) != "after" {
		t.Fatalf("after failover: %q", e.Message.Body)
	}
	if e.Redelivered {
		t.Fatal("a new message arrives redelivered")
	}
	q1.Ack(c, e.ID)
	eventually(t, "settled on n2", func() bool { return machineLen(q2) == 0 })
}
