package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// fakeNet links in-process brokers as the cluster transport does: casts
// between two nodes arrive in order, and links can be cut.
type fakeNet struct {
	mu    sync.Mutex
	peers map[string]*fakePeer
	down  map[string]bool // a node cut off from the others
	lanes map[[2]string]chan func()
}

type fakePeer struct {
	net    *fakeNet
	node   string
	mu     sync.Mutex
	calls  map[string]func(string, []byte) ([]byte, error)
	casts  map[string]func(string, []byte)
	onPeer []func(string, bool)
}

func newFakeNet() *fakeNet {
	return &fakeNet{peers: map[string]*fakePeer{}, down: map[string]bool{}, lanes: map[[2]string]chan func(){}}
}

func (n *fakeNet) peer(node string) *fakePeer {
	p := &fakePeer{net: n, node: node, calls: map[string]func(string, []byte) ([]byte, error){},
		casts: map[string]func(string, []byte){}}
	n.mu.Lock()
	n.peers[node] = p
	n.mu.Unlock()
	return p
}

func (n *fakeNet) linked(a, b string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return a == b || (!n.down[a] && !n.down[b] && n.peers[b] != nil)
}

// cut isolates a node and tells everyone.
func (n *fakeNet) cut(node string) {
	n.mu.Lock()
	n.down[node] = true
	var others []*fakePeer
	for name, p := range n.peers {
		if name != node {
			others = append(others, p)
		}
	}
	cut := n.peers[node]
	n.mu.Unlock()
	for _, p := range others {
		p.notify(node, false)
		cut.notify(p.node, false)
	}
}

// heal reconnects a node cut off, and tells everyone.
func (n *fakeNet) heal(node string) {
	n.mu.Lock()
	delete(n.down, node)
	var others []*fakePeer
	for name, p := range n.peers {
		if name != node {
			others = append(others, p)
		}
	}
	back := n.peers[node]
	n.mu.Unlock()
	for _, p := range others {
		p.notify(node, true)
		back.notify(p.node, true)
	}
}

func (p *fakePeer) notify(node string, up bool) {
	p.mu.Lock()
	fns := slices.Clone(p.onPeer)
	p.mu.Unlock()
	for _, fn := range fns {
		fn(node, up)
	}
}

func (p *fakePeer) Connected(node string) bool { return p.net.linked(p.node, node) }
func (p *fakePeer) Connect(string)             {}

func (p *fakePeer) HandleCall(method string, fn func(string, []byte) ([]byte, error)) {
	p.mu.Lock()
	p.calls[method] = fn
	p.mu.Unlock()
}

func (p *fakePeer) HandleCast(method string, fn func(string, []byte)) {
	p.mu.Lock()
	p.casts[method] = fn
	p.mu.Unlock()
}

func (p *fakePeer) OnPeer(fn func(string, bool)) {
	p.mu.Lock()
	p.onPeer = append(p.onPeer, fn)
	p.mu.Unlock()
}

var errFakeDown = errors.New("fake: node down")

func (p *fakePeer) target(node string) (*fakePeer, error) {
	if !p.net.linked(p.node, node) {
		return nil, errFakeDown
	}
	p.net.mu.Lock()
	defer p.net.mu.Unlock()
	return p.net.peers[node], nil
}

func (p *fakePeer) Cast(_ context.Context, node, method string, payload []byte) error {
	t, err := p.target(node)
	if err != nil {
		return err
	}
	t.mu.Lock()
	fn := t.casts[method]
	t.mu.Unlock()
	data := append([]byte(nil), payload...)
	from := p.node
	key := [2]string{from, node}
	p.net.mu.Lock()
	lane := p.net.lanes[key]
	if lane == nil {
		lane = make(chan func(), 1<<12)
		p.net.lanes[key] = lane
		go func() {
			for f := range lane {
				f()
			}
		}()
	}
	p.net.mu.Unlock()
	lane <- func() {
		if fn != nil && p.net.linked(from, node) {
			fn(from, data)
		}
	}
	return nil
}

func (p *fakePeer) Call(_ context.Context, node, method string, req []byte) ([]byte, error) {
	t, err := p.target(node)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	fn := t.calls[method]
	t.mu.Unlock()
	if fn == nil {
		return nil, fmt.Errorf("fake: no call %s", method)
	}
	return fn(p.node, append([]byte(nil), req...))
}

// testSink records deliveries.
type testSink struct {
	got       chan model.Entry
	cancelled chan string
}

func newTestSink() *testSink {
	return &testSink{got: make(chan model.Entry, 1024), cancelled: make(chan string, 16)}
}

func (s *testSink) CanDeliver(*Consumer) bool { return true }
func (s *testSink) Deliver(_ *Consumer, e model.Entry) error {
	s.got <- e
	return nil
}
func (s *testSink) ConsumerCancelled(_ *Consumer, tag string) { s.cancelled <- tag }

func (s *testSink) next(t *testing.T) model.Entry {
	t.Helper()
	select {
	case e := <-s.got:
		return e
	case <-time.After(5 * time.Second):
		t.Fatal("no delivery")
		return model.Entry{}
	}
}

func newLinkedCluster(t *testing.T, n int) (*fakeNet, []*Broker) {
	c, bs := newFakeCluster(t, n)
	net := newFakeNet()
	c.gmu.Lock()
	c.net = net
	c.gmu.Unlock()
	for i, b := range bs {
		b.SetPeers(net.peer(fmt.Sprintf("rabbit@n%d", i)))
	}
	return net, bs
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRemoteQueue(t *testing.T) {
	net, bs := newLinkedCluster(t, 2)
	home, _ := bs[0].VHost("/")
	away, _ := bs[1].VHost("/")
	if _, err := home.DeclareQueue("q", false, true, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	stub, ok := away.Queue("q")
	if !ok || !stub.IsRemote() {
		t.Fatalf("stand-in: %v", ok)
	}
	local, _ := home.Queue("q")
	if local.IsRemote() {
		t.Fatal("the home queue is a stand-in")
	}

	// Confirmed publishes from the other node.
	for i := 0; i < 3; i++ {
		done := make(chan bool, 1)
		var rejected bool
		msg := &model.Message{RoutingKey: "q", Body: []byte(fmt.Sprint(i)), Properties: model.Properties{DeliveryMode: 2}}
		res, err := away.PublishConfirmed("", "q", msg, func() { done <- !rejected }, func() { rejected = true })
		if err != nil || res.Routed != 1 {
			t.Fatalf("publish: %v %+v", err, res)
		}
		select {
		case ok := <-done:
			if !ok {
				t.Fatal("publish rejected")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no confirm")
		}
	}
	if ready, _ := local.Depth(); ready != 3 {
		t.Fatalf("home has %d messages", ready)
	}
	if ready, _ := stub.Depth(); ready != 3 {
		t.Fatalf("stand-in reports %d messages", ready)
	}

	// basic.get through the stand-in.
	e, remaining, ok := stub.Get(false)
	if !ok || string(e.Message.Body) != "0" || remaining != 2 {
		t.Fatalf("get: %v %q %d", ok, e.Message.Body, remaining)
	}
	stub.Ack(nil, e.ID)
	eventually(t, "get ack", func() bool { r, u := local.Depth(); return r == 2 && u == 0 })

	// A consumer with a prefetch of one.
	sink := newTestSink()
	c := &Consumer{Tag: "c1", Queue: stub, Prefetch: 1, Sink: sink}
	c.Ready.Store(true)
	q, qerr := away.QueueForUse("q", "")
	if qerr != nil {
		t.Fatal(qerr)
	}
	if err := q.AddConsumer(c); err != nil {
		t.Fatal(err)
	}
	first := sink.next(t)
	select {
	case e := <-sink.got:
		t.Fatalf("delivery beyond the prefetch: %q", e.Message.Body)
	case <-time.After(100 * time.Millisecond):
	}
	stub.Ack(c, first.ID)
	second := sink.next(t)
	if string(first.Message.Body) != "1" || string(second.Message.Body) != "2" {
		t.Fatalf("deliveries %q %q", first.Message.Body, second.Message.Body)
	}
	eventually(t, "one unacked", func() bool { r, u := local.Depth(); return r == 0 && u == 1 })

	// Exclusive queues are the owner node's.
	if _, err := away.DeclareQueue("excl", false, false, true, false, nil, "conn-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := home.QueueFor("excl", "conn-1"); err == nil || err.Code != CodeResourceLocked {
		t.Fatalf("another node's exclusive queue: %v", err)
	}

	// The queue's node is lost: the consumer is cancelled, the delivery
	// goes back to the queue, publishes are refused and the lost node's
	// exclusive queue goes.
	old := LostNodeGrace
	LostNodeGrace = 50 * time.Millisecond
	defer func() { LostNodeGrace = old }()
	net.cut("rabbit@n0")
	select {
	case <-sink.cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer not cancelled")
	}
	eventually(t, "requeue", func() bool { r, u := local.Depth(); return r == 1 && u == 0 })
	if _, err := away.QueueForUse("q", ""); err == nil || err.Code != CodeNotFound {
		t.Fatalf("queue of a lost node: %v", err)
	}
	res, err := away.PublishConfirmed("", "q", &model.Message{RoutingKey: "q"}, func() {}, nil)
	if err != nil || res.Rejected != 1 {
		t.Fatalf("a publish to a lost queue: %v %+v", err, res)
	}
	eventually(t, "the lost node's exclusive queue deleted", func() bool {
		_, ok := home.Queue("excl")
		return !ok
	})
}

func TestDropQueuesOf(t *testing.T) {
	_, brokers := newFakeCluster(t, 2)
	v0, _ := brokers[0].VHost("/")
	for _, q := range []struct {
		name               string
		durable, exclusive bool
	}{{"durable", true, false}, {"transient", false, false}, {"exclusive", false, true}} {
		owner := ""
		if q.exclusive {
			owner = "conn-1"
		}
		if _, err := v0.DeclareQueue(q.name, false, q.durable, q.exclusive, false, nil, owner); err != nil {
			t.Fatal(err)
		}
	}
	v1, _ := brokers[1].VHost("/")
	if len(v1.Queues()) != 3 {
		t.Fatalf("queues not replicated: %d", len(v1.Queues()))
	}
	names := func() []string {
		var out []string
		for _, q := range v1.Queues() {
			out = append(out, q.Name)
		}
		slices.Sort(out)
		return out
	}
	brokers[1].DropQueuesOf("rabbit@n0", false)
	eventually(t, "exclusive queue dropped", func() bool { return slices.Equal(names(), []string{"durable", "transient"}) })
	brokers[1].DropQueuesOf("rabbit@n0", true)
	eventually(t, "transient queue dropped", func() bool { return slices.Equal(names(), []string{"durable"}) })
}
