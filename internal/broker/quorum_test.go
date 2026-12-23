package broker

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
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
				if m.Type == raft.MsgSnap && m.Snapshot != nil && m.Snapshot.File != "" && spec.OpenSnapshot != nil {
					// As the node sends it: the image the group makes of
					// the snapshot, in a file of the receiver's.
					src, err := spec.OpenSnapshot(m.Snapshot.File)
					if err != nil {
						continue
					}
					img := filepath.Join(c.t.TempDir(), "image")
					out, _ := os.Create(img)
					_, _ = io.Copy(out, io.NewSectionReader(src, 0, src.Size()))
					out.Close()
					src.Close()
					snap := *m.Snapshot
					snap.File = img
					m.Snapshot = &snap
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
	if err := publishOne(b, queue, body); err != nil {
		t.Fatal(err)
	}
}

// publishOne publishes with a confirm and waits for it.
func publishOne(b *Broker, queue, body string) error {
	v, _ := b.VHost("/")
	done := make(chan bool, 1)
	var rejected atomic.Bool
	res, err := v.PublishConfirmed("", queue, &model.Message{RoutingKey: queue, Body: []byte(body)},
		func() { done <- !rejected.Load() }, func() { rejected.Store(true) })
	if err != nil || res.Routed == 0 || res.Rejected != 0 {
		return fmt.Errorf("publish %.10q: %v %+v", body, err, res)
	}
	select {
	case ok := <-done:
		if !ok {
			return fmt.Errorf("publish %.10q rejected", body)
		}
	case <-time.After(10 * time.Second):
		return fmt.Errorf("publish %.10q not confirmed", body)
	}
	return nil
}

func machineLen(q *Queue) int {
	if q.qq == nil {
		return -1
	}
	_, sm := q.qq.member()
	if sm == nil {
		return -1
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return len(sm.msgs)
}

func TestQuorumQueueReplicates(t *testing.T) {
	_, bs := newLinkedCluster(t, 3)
	v0, _ := bs[0].VHost("/")
	q0, err := v0.DeclareQueue("qq", false, true, false, false, quorumArgs(), "")
	if err != nil {
		t.Fatal(err)
	}
	if q0.qq == nil || len(q0.qq.memberList()) != 3 {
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
		_, sm := q2.qq.member()
		sm.mu.Lock()
		defer sm.mu.Unlock()
		for _, e := range sm.msgs {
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

func TestQuorumMembers(t *testing.T) {
	_, bs := newLinkedCluster(t, 3)
	v0, _ := bs[0].VHost("/")
	args := quorumArgs()
	args["x-quorum-initial-group-size"] = int32(2)
	q0, err := v0.DeclareQueue("qq", false, true, false, false, args, "")
	if err != nil {
		t.Fatal(err)
	}
	if m := q0.qq.memberList(); len(m) != 2 || !slices.Contains(m, "rabbit@n0") {
		t.Fatalf("members %v", m)
	}
	for i := range 3 {
		publishConfirmed(t, bs[0], "qq", fmt.Sprintf("m%d", i))
	}
	v2, _ := bs[2].VHost("/")
	q2, _ := v2.Queue("qq")
	if machineLen(q2) != -1 {
		t.Fatal("n2 is not a member yet")
	}

	// Added, n2 catches up.
	if err := bs[1].QuorumAddMember("/", "qq", "rabbit@n2"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "n2 caught up", func() bool { return machineLen(q2) == 3 })
	st, qerr := bs[2].QuorumStatus("/", "qq")
	if qerr != nil || len(st) != 3 {
		t.Fatalf("status %+v %v", st, qerr)
	}
	leaders := 0
	for _, s := range st {
		if s.State == "leader" {
			leaders++
		}
		if s.Membership != "voter" {
			t.Fatalf("%s is a %s", s.Node, s.Membership)
		}
	}
	if leaders != 1 {
		t.Fatalf("status %+v", st)
	}

	// Removing the leader moves the leadership and deletes its state.
	if err := bs[2].QuorumDeleteMember("/", "qq", "rabbit@n0"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "n0 left", func() bool { return machineLen(q0) == -1 })
	eventually(t, "a new leader", func() bool { l := q0.qq.leaderNode(); return l == "rabbit@n1" || l == "rabbit@n2" })
	if got := q0.qq.memberList(); !sameSet(got, []string{"rabbit@n1", "rabbit@n2"}) {
		t.Fatalf("members %v", got)
	}
	// The queue still works, from the node that left it too.
	publishConfirmed(t, bs[0], "qq", "m3")
	var bodies []string
	for range 4 {
		var e model.Entry
		var ok bool
		eventually(t, "a message", func() bool { e, _, ok = q0.Get(true); return ok })
		bodies = append(bodies, string(e.Message.Body))
	}
	if !slices.Equal(bodies, []string{"m0", "m1", "m2", "m3"}) {
		t.Fatalf("got %v", bodies)
	}

	// Critical nodes: with two members both are.
	if got := bs[1].QuorumCritical("rabbit@n1"); len(got) != 1 {
		t.Fatalf("critical: %d", len(got))
	}
	if got := bs[1].QuorumCritical("rabbit@n0"); len(got) != 0 {
		t.Fatalf("n0 critical: %d", len(got))
	}
}

// TestQuorumQueueBacklogPaged fills a quorum queue beyond its memory window:
// every member pages the bodies out, snapshots are files, and after the
// leader is lost the new one delivers the whole backlog in order.
func TestQuorumQueueBacklogPaged(t *testing.T) {
	net, bs := newLinkedCluster(t, 3)
	v0, _ := bs[0].VHost("/")
	q0, err := v0.DeclareQueue("qq", false, true, false, false, quorumArgs(), "")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "n0 leads", func() bool { return q0.qq.engineQueue() != nil })
	body := func(i int) string { return fmt.Sprintf("%06d", i) + strings.Repeat("x", 8<<10) }
	const n = 1500 // 12 MB, beyond the 8 MiB window
	var wg sync.WaitGroup
	sem := make(chan struct{}, 32)
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := publishOne(bs[0], "qq", body(i)); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for i, b := range bs {
		q, _ := mustVHost(b).Queue("qq")
		eventually(t, "replicated", func() bool { return machineLen(q) == n })
		g, sm := q.qq.member()
		sm.mu.Lock()
		resident, bytes, paged := sm.resident, sm.residentBytes, sm.page != nil
		sm.mu.Unlock()
		if resident > pageWindow || bytes > pageWindowBytes || !paged {
			t.Fatalf("n%d keeps %d messages, %d bytes in memory (paging store: %v)", i, resident, bytes, paged)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := g.TakeSnapshot(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
		if st := g.Status(); st.Snapshot == 0 {
			t.Fatalf("n%d took no snapshot", i)
		}
	}
	if info := q0.qq.engineQueue().Info(); info.Paged == 0 {
		t.Fatalf("the engine pages nothing out: %+v", info)
	}
	// Publishes in parallel do not keep their order: note the one each
	// member applied, then lose the leader.
	q1, _ := mustVHost(bs[1]).Queue("qq")
	_, sm1 := q1.qq.member()
	sm1.mu.Lock()
	order := sm1.sortedLocked()
	sm1.mu.Unlock()
	net.cut("rabbit@n0")
	eventually(t, "a new leader", func() bool { return q1.qq.target() != nil && q1.qq.leaderNode() != "rabbit@n0" })
	for k, want := range order {
		var e model.Entry
		eventually(t, "a message", func() bool {
			var ok bool
			e, _, ok = q1.Get(true)
			return ok
		})
		if e.ID != want.ID || e.Message == nil || len(e.Message.Body) != 6+8<<10 {
			t.Fatalf("message %d: id %d, want %d", k, e.ID, want.ID)
		}
		i, _ := strconv.Atoi(string(e.Message.Body[:6]))
		if string(e.Message.Body) != body(i) {
			t.Fatalf("message %d has a wrong body", k)
		}
	}
	if _, _, ok := q1.Get(true); ok {
		t.Fatal("more messages than published")
	}
}

func mustVHost(b *Broker) *VHost {
	v, _ := b.VHost("/")
	return v
}

// A publish forwarded to the leader of a quorum queue from another node is
// nacked when the leader cannot commit it: the leader's answer must carry
// the rejection, not only that the queue accepted the message.
func TestQuorumForwardedPublishNackedWithoutMajority(t *testing.T) {
	old := qqPublishTimeout
	qqPublishTimeout = 500 * time.Millisecond
	t.Cleanup(func() { qqPublishTimeout = old })

	c, bs := newFakeCluster(t, 3)
	net := newFakeNet()
	c.gmu.Lock()
	c.net = net
	c.gmu.Unlock()
	for i, b := range bs {
		b.SetPeers(net.peer(fmt.Sprintf("rabbit@n%d", i)))
	}
	v0, _ := bs[0].VHost("/")
	q0, err := v0.DeclareQueue("qq", false, true, false, false, quorumArgs(), "")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "n0 leads", func() bool { return q0.qq.engineQueue() != nil })
	publishConfirmed(t, bs[1], "qq", "before")

	// The followers go away: the leader still takes the publish, but no
	// majority can commit it.
	gid := quorumGroupID("/", "qq", q0.Inc)
	c.stopGroup("rabbit@n1", gid, false)
	c.stopGroup("rabbit@n2", gid, false)
	if err := publishOne(bs[1], "qq", "lost"); err == nil {
		t.Fatal("a publish that could not commit was confirmed")
	}
}
