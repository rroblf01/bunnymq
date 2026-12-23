package broker

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// Peers is the link to the other nodes of a cluster, as the cluster
// transport provides it. Casts from one node are handled in the order sent.
type Peers interface {
	Connected(node string) bool
	Connect(node string)
	Cast(ctx context.Context, node, method string, payload []byte) error
	Call(ctx context.Context, node, method string, req []byte) ([]byte, error)
	HandleCall(method string, fn func(from string, req []byte) ([]byte, error))
	HandleCast(method string, fn func(from string, payload []byte))
	OnPeer(fn func(node string, up bool))
}

// Methods of the queue protocol between nodes.
const (
	mPublish   = "q.publish"   // cast to the queue's node: seq, vhost, queue, entry
	mPublished = "q.published" // cast back: seq, accepted
	mConsume   = "q.consume"   // call: register a proxy consumer
	mDeliver   = "q.deliver"   // cast to the consumer's node: cid, entry
	mCredit    = "q.credit"    // cast to the queue's node: cid, n
	mSettle    = "q.settle"    // cast to the queue's node: cid, op, vhost, queue, id
	mCancel    = "q.cancel"    // cast to the queue's node: cid, ids to release
	mGet       = "q.get"       // call: basic.get
	mPurge     = "q.purge"     // call
	mStatus    = "q.status"    // call: every queue's counters and consumers
)

// Settlement operations.
const (
	settleAck byte = iota
	settleRequeue
	settleRelease
	settleReject
)

// remoteWindow is the number of deliveries a proxy consumer without a
// prefetch limit may have in flight from the queue's node.
const remoteWindow = 256

// remoteTimeout bounds the calls to a queue's node.
const remoteTimeout = 30 * time.Second

// remote is the broker's side of the queue protocol.
type remote struct {
	b      *Broker
	p      Peers
	nextID atomic.Uint64

	mu sync.Mutex
	// On a consumer's node: the proxies by id, and the publishes waiting
	// for their queue's answer by sequence number.
	proxies map[uint64]*proxy
	pending map[uint64]pendingPublish
	// On a queue's node: the consumers of other nodes, and the messages
	// they hold from basic.get.
	homed map[homedKey]*remoteConsumer
	gets  map[string]map[getKey]struct{}

	// statuses caches, by node, the counters of the queues it holds.
	statuses map[string]*nodeStatus
}

// nodeStatus is the counters of the queues one node holds, fetched at once.
type nodeStatus struct {
	mu     sync.Mutex
	at     time.Time
	ok     bool
	queues map[string]queueStatus // by vhost and name
}

type homedKey struct {
	node string
	cid  uint64
}

type getKey struct {
	vhost, queue string
	id           uint64
}

type pendingPublish struct {
	node string
	d    *durability
}

// SetPeers links the broker to the other nodes, so that it can use the
// queues they hold and serve its own to them.
func (b *Broker) SetPeers(p Peers) {
	if p == nil {
		b.mu.Lock()
		b.remote = nil
		b.mu.Unlock()
		return
	}
	r := &remote{b: b, p: p, proxies: map[uint64]*proxy{}, pending: map[uint64]pendingPublish{},
		homed: map[homedKey]*remoteConsumer{}, gets: map[string]map[getKey]struct{}{}, statuses: map[string]*nodeStatus{}}
	p.HandleCast(mPublish, r.onPublish)
	p.HandleCast(mPublished, r.onPublished)
	p.HandleCall(mConsume, r.onConsume)
	p.HandleCast(mDeliver, r.onDeliver)
	p.HandleCast(mCredit, r.onCredit)
	p.HandleCast(mSettle, r.onSettle)
	p.HandleCast(mCancel, r.onCancel)
	p.HandleCall(mGet, r.onGet)
	p.HandleCall(mPurge, r.onPurge)
	p.HandleCall(mStatus, r.onStatus)
	p.OnPeer(r.peerChanged)
	r.handleQuorum()
	b.mu.Lock()
	b.remote = r
	b.mu.Unlock()
}

func (b *Broker) remoteLink() *remote {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.remote
}

// ---- encoding ---------------------------------------------------------------

func putUint(b []byte, v uint64) []byte { return binary.AppendUvarint(b, v) }

func putString(b []byte, s string) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

type reader struct {
	b   []byte
	bad bool
}

func (r *reader) uint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.bad = true
		r.b = nil
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) string() string {
	n := r.uint()
	if n > uint64(len(r.b)) {
		r.bad = true
		r.b = nil
		return ""
	}
	s := string(r.b[:n])
	r.b = r.b[n:]
	return s
}

func (r *reader) byte() byte {
	if len(r.b) == 0 {
		r.bad = true
		return 0
	}
	c := r.b[0]
	r.b = r.b[1:]
	return c
}

func (r *reader) entry() (model.Entry, bool) {
	if r.bad {
		return model.Entry{}, false
	}
	return store.DecodeEntry(r.b)
}

// errorReply carries an *Error in a call's answer.
type errorReply struct {
	Code uint16 `json:"code,omitempty"`
	Text string `json:"text,omitempty"`
}

func (e errorReply) err() *Error {
	if e.Code == 0 {
		return nil
	}
	return &Error{Code: e.Code, Text: e.Text}
}

func replyOf(err *Error) errorReply {
	if err == nil {
		return errorReply{}
	}
	return errorReply{Code: err.Code, Text: err.Text}
}

// ---- the queue's node -------------------------------------------------------

// homeQueue finds a queue this node holds.
func (r *remote) homeQueue(vhost, name string) (*Queue, *Error) {
	v, ok := r.b.VHost(vhost)
	if !ok {
		return nil, errf(CodeNotFound, "no vhost '%s'", vhost)
	}
	q, ok := v.Queue(name)
	if ok && q.qq != nil {
		// A quorum queue is served by its leader's engine.
		if e := q.qq.engineQueue(); e != nil {
			return e, nil
		}
		ok = false
	}
	if !ok || q.remote != nil {
		return nil, errf(CodeNotFound, "no queue '%s' in vhost '%s'", name, vhost)
	}
	return q, nil
}

func (r *remote) onPublish(from string, payload []byte) {
	rd := &reader{b: payload}
	seq := rd.uint()
	vhost, name := rd.string(), rd.string()
	e, ok := rd.entry()
	answer := func(accepted bool) {
		if seq == 0 {
			return
		}
		out := putUint(nil, seq)
		if accepted {
			out = append(out, 1)
		} else {
			out = append(out, 0)
		}
		ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout)
		defer cancel()
		_ = r.p.Cast(ctx, from, mPublished, out)
	}
	if !ok {
		answer(false)
		return
	}
	q, qerr := r.homeQueue(vhost, name)
	if qerr != nil {
		answer(false)
		return
	}
	e.ID = r.b.NextID()
	var accepted, refused atomic.Bool
	d := newDurability(func() { answer(accepted.Load() && !refused.Load()) })
	// A quorum queue refuses the message after accepting it when its group
	// cannot commit it (the leader lost its place, or no majority answers):
	// tell the publisher's node, which would confirm it otherwise.
	d.rejected = func() { refused.Store(true) }
	got, err := q.offer(e, d)
	accepted.Store(got && err == nil)
	d.release()
}

type consumeRequest struct {
	VHost      string        `json:"vhost"`
	Queue      string        `json:"queue"`
	CID        uint64        `json:"cid"`
	Tag        string        `json:"tag"`
	NoAck      bool          `json:"no_ack,omitempty"`
	Exclusive  bool          `json:"exclusive,omitempty"`
	Priority   int           `json:"priority,omitempty"`
	Timeout    time.Duration `json:"timeout,omitempty"`
	HasTimeout bool          `json:"has_timeout,omitempty"`
	Credit     int           `json:"credit"`
}

func (r *remote) onConsume(from string, req []byte) ([]byte, error) {
	var cr consumeRequest
	if err := json.Unmarshal(req, &cr); err != nil {
		return nil, err
	}
	q, qerr := r.homeQueue(cr.VHost, cr.Queue)
	if qerr != nil {
		return json.Marshal(replyOf(qerr))
	}
	rc := &remoteConsumer{r: r, node: from, cid: cr.CID, q: q, credit: cr.Credit, unacked: map[uint64]struct{}{}}
	c := &Consumer{Tag: cr.Tag, Queue: q, NoAck: cr.NoAck, Exclusive: cr.Exclusive, Priority: cr.Priority,
		Sink: rc, Timeout: cr.Timeout, HasTimeout: cr.HasTimeout}
	c.Ready.Store(true)
	rc.c = c
	key := homedKey{from, cr.CID}
	r.mu.Lock()
	r.homed[key] = rc
	r.mu.Unlock()
	if err := q.AddConsumer(c); err != nil {
		r.mu.Lock()
		delete(r.homed, key)
		r.mu.Unlock()
		return json.Marshal(replyOf(err))
	}
	return json.Marshal(errorReply{})
}

func (r *remote) homedConsumer(from string, cid uint64) *remoteConsumer {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.homed[homedKey{from, cid}]
}

func (r *remote) onCredit(from string, payload []byte) {
	rd := &reader{b: payload}
	cid, n := rd.uint(), rd.uint()
	if rc := r.homedConsumer(from, cid); rc != nil && !rd.bad {
		rc.mu.Lock()
		rc.credit += int(n)
		rc.mu.Unlock()
		rc.q.Notify()
	}
}

func (r *remote) onSettle(from string, payload []byte) {
	rd := &reader{b: payload}
	cid, op := rd.uint(), rd.byte()
	vhost, name, id := rd.string(), rd.string(), rd.uint()
	if rd.bad {
		return
	}
	if cid == 0 {
		// A message of basic.get.
		q, err := r.homeQueue(vhost, name)
		r.mu.Lock()
		delete(r.gets[from], getKey{vhost, name, id})
		r.mu.Unlock()
		if err == nil {
			settle(q, nil, op, id)
		}
		return
	}
	rc := r.homedConsumer(from, cid)
	if rc == nil {
		return
	}
	rc.mu.Lock()
	delete(rc.unacked, id)
	rc.mu.Unlock()
	settle(rc.q, rc.c, op, id)
	rc.forgetIfDone()
}

func settle(q *Queue, c *Consumer, op byte, id uint64) {
	switch op {
	case settleAck:
		q.Ack(c, id)
	case settleRequeue:
		q.Requeue(c, id)
	case settleRelease:
		q.Release(c, id)
	case settleReject:
		q.Reject(c, id, false)
	}
}

func (r *remote) onCancel(from string, payload []byte) {
	rd := &reader{b: payload}
	cid := rd.uint()
	rc := r.homedConsumer(from, cid)
	if rc == nil {
		return
	}
	// The deliveries the consumer's node had not handed on yet.
	for n := rd.uint(); n > 0 && !rd.bad; n-- {
		id := rd.uint()
		rc.mu.Lock()
		delete(rc.unacked, id)
		rc.mu.Unlock()
		rc.q.Release(rc.c, id)
	}
	rc.mu.Lock()
	rc.cancelled = true
	rc.mu.Unlock()
	rc.q.RemoveConsumer(rc.c)
	rc.forgetIfDone()
}

type getRequest struct {
	VHost string `json:"vhost"`
	Queue string `json:"queue"`
	NoAck bool   `json:"no_ack,omitempty"`
}

func (r *remote) onGet(from string, req []byte) ([]byte, error) {
	var gr getRequest
	if err := json.Unmarshal(req, &gr); err != nil {
		return nil, err
	}
	q, qerr := r.homeQueue(gr.VHost, gr.Queue)
	if qerr != nil {
		return nil, qerr
	}
	e, remaining, ok := q.Get(gr.NoAck)
	if !ok {
		return []byte{0}, nil
	}
	if !gr.NoAck {
		r.mu.Lock()
		if r.gets[from] == nil {
			r.gets[from] = map[getKey]struct{}{}
		}
		r.gets[from][getKey{gr.VHost, gr.Queue, e.ID}] = struct{}{}
		r.mu.Unlock()
	}
	out := putUint([]byte{1}, uint64(remaining))
	return store.AppendEntry(out, e), nil
}

func (r *remote) onPurge(_ string, req []byte) ([]byte, error) {
	var gr getRequest
	if err := json.Unmarshal(req, &gr); err != nil {
		return nil, err
	}
	q, qerr := r.homeQueue(gr.VHost, gr.Queue)
	if qerr != nil {
		return nil, qerr
	}
	return json.Marshal(q.Purge())
}

// queueStatus is what a queue's node reports of it.
type queueStatus struct {
	Ready, Unacked            int
	ReadyBytes, UnackedBytes  int64
	ReadyRAM, Paged           int
	ReadyRAMBytes, PagedBytes int64
	Consumers                 int
	Stats                     QueueStats
	IdleSince                 time.Time
}

func (r *remote) onStatus(string, []byte) ([]byte, error) {
	out := map[string]queueStatus{}
	for _, v := range r.b.VHosts() {
		for _, q := range v.Queues() {
			if q.IsRemote() {
				continue
			}
			i := q.Info()
			out[v.Name+"\x00"+q.Name] = queueStatus{Ready: i.Ready, Unacked: i.Unacked, ReadyBytes: i.ReadyBytes,
				UnackedBytes: i.UnackedBytes, ReadyRAM: i.ReadyRAM, Paged: i.Paged, ReadyRAMBytes: i.ReadyRAMBytes,
				PagedBytes: i.PagedBytes, Consumers: i.Consumers, Stats: i.Stats, IdleSince: i.IdleSince}
		}
	}
	return json.Marshal(out)
}

// remoteConsumer stands, on a queue's node, for a consumer of another node.
// It is the consumer's delivery sink: deliveries go over the link, as many
// as the credit the consumer's node granted.
type remoteConsumer struct {
	r    *remote
	node string
	cid  uint64
	q    *Queue
	c    *Consumer

	mu        sync.Mutex
	credit    int
	unacked   map[uint64]struct{}
	cancelled bool
}

func (rc *remoteConsumer) CanDeliver(*Consumer) bool {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.credit > 0 && !rc.cancelled
}

var errNoCredit = errors.New("broker: no credit")

func (rc *remoteConsumer) Deliver(c *Consumer, e model.Entry) error {
	rc.mu.Lock()
	if rc.credit <= 0 || rc.cancelled {
		rc.mu.Unlock()
		return errNoCredit
	}
	rc.credit--
	if !c.NoAck {
		rc.unacked[e.ID] = struct{}{}
	}
	rc.mu.Unlock()
	payload := store.AppendEntry(putUint(nil, rc.cid), e)
	ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout)
	defer cancel()
	if err := rc.r.p.Cast(ctx, rc.node, mDeliver, payload); err != nil {
		rc.mu.Lock()
		delete(rc.unacked, e.ID)
		rc.mu.Unlock()
		return err
	}
	return nil
}

// ConsumerCancelled is called as the queue is deleted: the consumer's node
// deletes its copy of the queue too, which cancels the consumer there.
func (rc *remoteConsumer) ConsumerCancelled(*Consumer, string) {
	rc.r.mu.Lock()
	delete(rc.r.homed, homedKey{rc.node, rc.cid})
	rc.r.mu.Unlock()
}

// forgetIfDone drops a cancelled consumer once its deliveries are settled.
func (rc *remoteConsumer) forgetIfDone() {
	rc.mu.Lock()
	done := rc.cancelled && len(rc.unacked) == 0
	rc.mu.Unlock()
	if done {
		rc.r.mu.Lock()
		delete(rc.r.homed, homedKey{rc.node, rc.cid})
		rc.r.mu.Unlock()
	}
}

// ---- the consumer's node ----------------------------------------------------

// remoteQueue makes a Queue the local stand-in of a queue another node
// holds: operations on it are forwarded there.
type remoteQueue struct {
	r    *remote
	home string
	// front is set on a quorum queue's stand-in: its consumers belong to
	// the front, which moves them when the leader changes.
	front *quorum

	// proxies are the local consumers, guarded by the queue's lock.
	proxies map[*Consumer]*proxy
}

// newRemoteQueue makes the stand-in of a queue held by home.
func newRemoteQueue(v *VHost, r *remote, name, home string, durable, exclusive, autoDelete bool, args model.Table, owner string) *Queue {
	if args == nil {
		args = model.Table{}
	}
	q := &Queue{
		Name: name, VHost: v, Durable: durable, Exclusive: exclusive,
		AutoDelete: autoDelete, Args: args, Owner: owner, Home: home,
		Opts:    parseQueueOptions(args),
		unacked: make(map[uint64]model.Entry),
		remote:  &remoteQueue{r: r, home: home, proxies: map[*Consumer]*proxy{}},
	}
	q.cond = sync.NewCond(&q.mu)
	q.levels = make([]fifo, max(q.Opts.MaxPriority, 0)+1)
	q.lastUsed = time.Now()
	return q
}

// available reports whether the queue's node can be reached, connecting to
// it if need be.
func (rq *remoteQueue) available() bool {
	if rq.r.p.Connected(rq.home) {
		return true
	}
	rq.r.p.Connect(rq.home)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		if rq.r.p.Connected(rq.home) {
			return true
		}
	}
	return false
}

func stoppedError(q *Queue) *Error {
	return errf(CodeNotFound, "queue '%s' in vhost '%s' process is stopped by supervisor", q.Name, q.VHost.Name)
}

func (rq *remoteQueue) call(q *Queue, method string, req any) ([]byte, *Error) {
	data, err := json.Marshal(req)
	if err != nil {
		return nil, errf(CodeInternalError, "%v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout)
	defer cancel()
	out, err := rq.r.p.Call(ctx, rq.home, method, data)
	if err != nil {
		// The node is unreachable, or no longer has the queue.
		return nil, stoppedError(q)
	}
	return out, nil
}

func (rq *remoteQueue) offer(q *Queue, e model.Entry, d *durability) (bool, *Error) {
	r := rq.r
	if !r.p.Connected(rq.home) && !rq.available() {
		return false, nil
	}
	var seq uint64
	if d != nil {
		seq = r.nextID.Add(1)
		d.add()
		r.mu.Lock()
		r.pending[seq] = pendingPublish{node: rq.home, d: d}
		r.mu.Unlock()
	}
	payload := putString(putString(putUint(nil, seq), q.VHost.Name), q.Name)
	payload = store.AppendEntry(payload, e)
	ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout)
	defer cancel()
	if err := r.p.Cast(ctx, rq.home, mPublish, payload); err != nil {
		if seq != 0 {
			r.finishPublish(seq, false)
		}
		return false, nil
	}
	return true, nil
}

func (r *remote) onPublished(_ string, payload []byte) {
	rd := &reader{b: payload}
	seq, ok := rd.uint(), rd.byte()
	if !rd.bad {
		r.finishPublish(seq, ok == 1)
	}
}

func (r *remote) finishPublish(seq uint64, accepted bool) {
	r.mu.Lock()
	p, ok := r.pending[seq]
	delete(r.pending, seq)
	r.mu.Unlock()
	if !ok {
		return
	}
	if !accepted {
		p.d.reject()
	}
	p.d.release()
}

func (rq *remoteQueue) addConsumer(q *Queue, c *Consumer) *Error {
	if q.Opts.QueueType == "stream" {
		return errf(CodeNotImplemented, "consuming from stream queue '%s' in vhost '%s' on another node is not supported", q.Name, q.VHost.Name)
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return errf(CodeNotFound, "queue %q is closed", q.Name)
	}
	for _, other := range q.consumers {
		if other.Tag == c.Tag {
			q.mu.Unlock()
			return errf(CodePreconditionFail, "consumer tag %q already in use", c.Tag)
		}
	}
	q.mu.Unlock()
	if !rq.available() {
		return stoppedError(q)
	}
	r := rq.r
	p := &proxy{rq: rq, q: q, c: c, cid: r.nextID.Add(1)}
	p.avail = p.limit()
	r.mu.Lock()
	r.proxies[p.cid] = p
	r.mu.Unlock()
	q.mu.Lock()
	rq.proxies[c] = p
	q.mu.Unlock()
	fail := func(err *Error) *Error {
		r.mu.Lock()
		delete(r.proxies, p.cid)
		r.mu.Unlock()
		q.mu.Lock()
		delete(rq.proxies, c)
		q.mu.Unlock()
		return err
	}
	out, err := rq.call(q, mConsume, consumeRequest{VHost: q.VHost.Name, Queue: q.Name, CID: p.cid, Tag: c.Tag,
		NoAck: c.NoAck, Exclusive: c.Exclusive, Priority: c.Priority, Timeout: c.Timeout, HasTimeout: c.HasTimeout,
		Credit: p.avail})
	if err != nil {
		return fail(err)
	}
	var rep errorReply
	if jerr := json.Unmarshal(out, &rep); jerr != nil {
		return fail(errf(CodeInternalError, "%v", jerr))
	}
	if e := rep.err(); e != nil {
		return fail(e)
	}
	q.mu.Lock()
	q.consumers = append(q.consumers, c)
	q.hadConsumers = true
	q.mu.Unlock()
	p.flush()
	return nil
}

func (rq *remoteQueue) removeConsumer(q *Queue, c *Consumer) {
	q.mu.Lock()
	for i, other := range q.consumers {
		if other == c {
			q.consumers = append(q.consumers[:i], q.consumers[i+1:]...)
			break
		}
	}
	c.Closed = true
	p := rq.proxies[c]
	q.mu.Unlock()
	if p == nil {
		return
	}
	p.cancel(true)
}

// settle forwards a settlement; c is nil for a message of basic.get.
func (rq *remoteQueue) settle(q *Queue, c *Consumer, op byte, id uint64) bool {
	var cid uint64
	var p *proxy
	if c != nil {
		q.mu.Lock()
		p = rq.proxies[c]
		if p != nil && !c.NoAck && c.InFlight > 0 {
			c.InFlight--
		}
		q.mu.Unlock()
		if p == nil {
			return false
		}
		cid = p.cid
	}
	payload := append(putUint(nil, cid), op)
	payload = putUint(putString(putString(payload, q.VHost.Name), q.Name), id)
	ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout)
	defer cancel()
	_ = rq.r.p.Cast(ctx, rq.home, mSettle, payload)
	if p != nil {
		p.flush()
		p.forgetIfDone()
	}
	return true
}

func (rq *remoteQueue) get(q *Queue, noAck bool) (model.Entry, int, bool) {
	out, err := rq.call(q, mGet, getRequest{VHost: q.VHost.Name, Queue: q.Name, NoAck: noAck})
	if err != nil || len(out) == 0 || out[0] != 1 {
		return model.Entry{}, 0, false
	}
	rd := &reader{b: out[1:]}
	remaining := rd.uint()
	e, ok := rd.entry()
	if !ok {
		return model.Entry{}, 0, false
	}
	return e, int(remaining), true
}

func (rq *remoteQueue) purge(q *Queue) int {
	out, err := rq.call(q, mPurge, getRequest{VHost: q.VHost.Name, Queue: q.Name})
	if err != nil {
		return 0
	}
	var n int
	_ = json.Unmarshal(out, &n)
	return n
}

// queueStatus returns the queue's counters. Those of every queue of its
// node are fetched at once and reused for a moment, so that listing many
// queues costs one call per node.
func (rq *remoteQueue) queueStatus(q *Queue) (queueStatus, bool) {
	return rq.status(q, 500*time.Millisecond)
}

// status returns the queue's status on its home node, asking it again when
// the last answer is older than maxAge.
func (rq *remoteQueue) status(q *Queue, maxAge time.Duration) (queueStatus, bool) {
	r := rq.r
	r.mu.Lock()
	ns := r.statuses[rq.home]
	if ns == nil {
		ns = &nodeStatus{}
		r.statuses[rq.home] = ns
	}
	r.mu.Unlock()
	ns.mu.Lock()
	defer ns.mu.Unlock()
	if time.Since(ns.at) >= maxAge {
		ns.at, ns.ok, ns.queues = time.Now(), false, nil
		if r.p.Connected(rq.home) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			out, err := r.p.Call(ctx, rq.home, mStatus, nil)
			cancel()
			if err == nil && json.Unmarshal(out, &ns.queues) == nil {
				ns.ok = true
			}
		}
	}
	st, ok := ns.queues[q.VHost.Name+"\x00"+q.Name]
	return st, ok && ns.ok
}

// Running reports whether the queue can be used: it is on this node, or its
// node is reachable.
func (q *Queue) Running() bool {
	if q.qq != nil {
		return q.qq.running()
	}
	if q.remote == nil {
		return true
	}
	return q.remote.r.p.Connected(q.remote.home)
}

// IsRemote reports whether another node holds the queue: for a quorum
// queue, whether another node leads it.
func (q *Queue) IsRemote() bool {
	if q.qq != nil {
		return q.qq.engineQueue() == nil
	}
	return q.remote != nil
}

// closeRemote closes the stand-in of a deleted queue: its consumers are
// cancelled.
func (rq *remoteQueue) close(q *Queue) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	consumers := append([]*Consumer(nil), q.consumers...)
	proxies := make([]*proxy, 0, len(rq.proxies))
	for _, p := range rq.proxies {
		proxies = append(proxies, p)
	}
	q.mu.Unlock()
	for _, p := range proxies {
		p.cancel(false)
	}
	for _, c := range consumers {
		if n, ok := c.Sink.(interface{ ConsumerCancelled(*Consumer, string) }); ok {
			n.ConsumerCancelled(c, c.Tag)
		}
	}
}

// closeQuiet drops a quorum queue's stand-in as the queue's leader moves:
// its proxies are cancelled on the old leader's node, but the consumers are
// not, as they move to the new one.
func (rq *remoteQueue) closeQuiet(q *Queue) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	proxies := make([]*proxy, 0, len(rq.proxies))
	for _, p := range rq.proxies {
		proxies = append(proxies, p)
	}
	q.consumers = nil
	q.mu.Unlock()
	for _, p := range proxies {
		go p.cancel(true)
	}
}

// proxy is a local consumer of a remote queue: deliveries arrive from the
// queue's node and wait here until the consumer can take them.
type proxy struct {
	rq  *remoteQueue
	q   *Queue
	c   *Consumer
	cid uint64

	mu        sync.Mutex
	buf       []model.Entry
	avail     int // credit the queue's node holds
	flushing  bool
	cancelled bool
}

func (p *proxy) limit() int {
	if !p.c.NoAck && p.c.Prefetch > 0 {
		return p.c.Prefetch
	}
	return remoteWindow
}

func (r *remote) onDeliver(_ string, payload []byte) {
	rd := &reader{b: payload}
	cid := rd.uint()
	e, ok := rd.entry()
	if !ok {
		return
	}
	r.mu.Lock()
	p := r.proxies[cid]
	r.mu.Unlock()
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.avail > 0 {
		p.avail--
	}
	if p.cancelled {
		p.mu.Unlock()
		if !p.c.NoAck {
			p.release([]uint64{e.ID})
		}
		return
	}
	p.buf = append(p.buf, e)
	p.mu.Unlock()
	p.flush()
}

// flush hands buffered deliveries to the consumer while it can take them,
// then tops the credit up.
func (p *proxy) flush() {
	p.mu.Lock()
	if p.flushing {
		p.mu.Unlock()
		return
	}
	p.flushing = true
	for len(p.buf) > 0 && !p.cancelled {
		p.q.mu.Lock()
		ok := !p.c.Closed && p.c.canDeliver()
		if ok && !p.c.NoAck {
			p.c.InFlight++
		}
		p.q.mu.Unlock()
		if !ok {
			break
		}
		e := p.buf[0]
		p.buf = p.buf[1:]
		p.mu.Unlock()
		if err := p.c.Sink.Deliver(p.c, e); err != nil {
			if !p.c.NoAck {
				p.q.mu.Lock()
				if p.c.InFlight > 0 {
					p.c.InFlight--
				}
				p.q.mu.Unlock()
				p.release([]uint64{e.ID})
			}
		}
		p.mu.Lock()
	}
	p.flushing = false
	credit := 0
	if !p.cancelled {
		inflight := 0
		if !p.c.NoAck {
			p.q.mu.Lock()
			inflight = p.c.InFlight
			p.q.mu.Unlock()
		}
		limit := p.limit()
		need := limit - inflight - len(p.buf) - p.avail
		if need > 0 && (p.avail == 0 || need >= (limit+1)/2) {
			credit = need
			p.avail += need
		}
	}
	p.mu.Unlock()
	if credit > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout)
		defer cancel()
		_ = p.rq.r.p.Cast(ctx, p.rq.home, mCredit, putUint(putUint(nil, p.cid), uint64(credit)))
	}
}

// release gives deliveries back to the queue's node, as not handed on.
func (p *proxy) release(ids []uint64) {
	for _, id := range ids {
		payload := putUint(nil, p.cid)
		payload = append(payload, settleRelease)
		payload = putUint(putString(putString(payload, p.q.VHost.Name), p.q.Name), id)
		ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout)
		_ = p.rq.r.p.Cast(ctx, p.rq.home, mSettle, payload)
		cancel()
	}
}

// cancel stops the proxy; notify tells the queue's node, which releases
// the deliveries still buffered here.
func (p *proxy) cancel(notify bool) {
	p.mu.Lock()
	if p.cancelled {
		p.mu.Unlock()
		return
	}
	p.cancelled = true
	buffered := p.buf
	p.buf = nil
	p.mu.Unlock()
	if notify {
		payload := putUint(nil, p.cid)
		var ids []uint64
		if !p.c.NoAck {
			for _, e := range buffered {
				ids = append(ids, e.ID)
			}
		}
		payload = putUint(payload, uint64(len(ids)))
		for _, id := range ids {
			payload = putUint(payload, id)
		}
		ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout)
		_ = p.rq.r.p.Cast(ctx, p.rq.home, mCancel, payload)
		cancel()
	}
	p.forgetIfDone()
}

// forgetIfDone drops a cancelled proxy once its deliveries are settled.
func (p *proxy) forgetIfDone() {
	p.mu.Lock()
	cancelled := p.cancelled
	p.mu.Unlock()
	if !cancelled {
		return
	}
	p.q.mu.Lock()
	done := p.c.NoAck || p.c.InFlight == 0 || p.q.closed
	if done {
		delete(p.rq.proxies, p.c)
	}
	p.q.mu.Unlock()
	if done {
		p.rq.r.mu.Lock()
		delete(p.rq.r.proxies, p.cid)
		p.rq.r.mu.Unlock()
	}
}

// ---- nodes going down -------------------------------------------------------

// LostNodeGrace is how long a node stays unreachable before its exclusive
// queues are deleted.
var LostNodeGrace = 5 * time.Second

// DropQueuesOf deletes the exclusive queues node held, as RabbitMQ does
// when a node is lost (they died with its connections), and with transient
// its transient queues too, as when the node restarts or is forgotten:
// until then they are listed as down. The queues are chosen when the
// command is applied, so a restarting node that has not caught up with the
// log yet still finds the queues it declared before it stopped. It runs in
// the background, waiting for a majority if need be.
func (b *Broker) DropQueuesOf(node string, transient bool) {
	c := &command{Op: opNodeQueuesDrop, Actor: InternalActor, Home: node}
	if transient {
		c.Kind = "transient"
	}
	go func() {
		for range 20 {
			b.mu.RLock()
			closed := b.closed
			b.mu.RUnlock()
			if closed || b.exec(c) == nil {
				return
			}
		}
	}()
}

// applyNodeQueuesDrop deletes the exclusive queues of node c.Home, and its
// transient ones when c.Kind is "transient".
func applyNodeQueuesDrop(b *Broker, c *command) error {
	for _, v := range b.VHosts() {
		for _, q := range v.Queues() {
			if q.Home == c.Home && (q.Exclusive || c.Kind == "transient" && !q.Durable) {
				v.removeQueue(c.Actor, q.Name)
			}
		}
	}
	return nil
}

// RunsSingletons reports whether this node runs what a cluster runs once
// (dynamic shovels, federation links): the first running member does.
func (b *Broker) RunsSingletons() bool {
	r := b.replicator()
	if r == nil {
		return true
	}
	m, ok := r.(interface{ Running() []string })
	if !ok {
		return true
	}
	running := m.Running()
	slices.Sort(running)
	return len(running) == 0 || running[0] == r.Self()
}

// OnSingletonsMoved registers fn, called when the node that runs the
// singletons may have changed, as nodes come and go.
func (b *Broker) OnSingletonsMoved(fn func()) {
	b.mu.Lock()
	b.singletonWatchers = append(b.singletonWatchers, fn)
	b.mu.Unlock()
}

func (b *Broker) singletonsMoved() {
	b.mu.RLock()
	fns := slices.Clone(b.singletonWatchers)
	b.mu.RUnlock()
	for _, fn := range fns {
		fn()
	}
}

func (r *remote) peerChanged(node string, up bool) {
	go r.b.singletonsMoved()
	if up {
		return
	}
	grace := LostNodeGrace
	go func() {
		time.Sleep(grace)
		if !r.p.Connected(node) {
			r.b.DropQueuesOf(node, false)
		}
	}()
	// As the queue's node: the consumers and basic.get messages of the
	// lost node go back to their queues.
	r.mu.Lock()
	var lost []*remoteConsumer
	for k, rc := range r.homed {
		if k.node == node {
			lost = append(lost, rc)
			delete(r.homed, k)
		}
	}
	gets := r.gets[node]
	delete(r.gets, node)
	// As the consumer's node: the proxies and publishes of its queues.
	var proxies []*proxy
	for id, p := range r.proxies {
		if p.rq.home == node {
			proxies = append(proxies, p)
			delete(r.proxies, id)
		}
	}
	var seqs []uint64
	for seq, p := range r.pending {
		if p.node == node {
			seqs = append(seqs, seq)
		}
	}
	r.mu.Unlock()

	for _, rc := range lost {
		rc.mu.Lock()
		rc.cancelled = true
		ids := make([]uint64, 0, len(rc.unacked))
		for id := range rc.unacked {
			ids = append(ids, id)
		}
		rc.unacked = map[uint64]struct{}{}
		rc.mu.Unlock()
		rc.q.RemoveConsumer(rc.c)
		for _, id := range ids {
			rc.q.Requeue(rc.c, id)
		}
	}
	for k := range gets {
		if q, err := r.homeQueue(k.vhost, k.queue); err == nil {
			q.Requeue(nil, k.id)
		}
	}
	for _, seq := range seqs {
		r.finishPublish(seq, false)
	}
	// RabbitMQ cancels the consumers of a queue whose node is lost; those
	// of a quorum queue wait for its next leader.
	for _, p := range proxies {
		p.mu.Lock()
		p.cancelled = true
		p.buf = nil
		p.mu.Unlock()
		if f := p.rq.front; f != nil {
			p.q.mu.Lock()
			delete(p.rq.proxies, p.c)
			p.q.mu.Unlock()
			f.wake()
			continue
		}
		q, c := p.q, p.c
		q.mu.Lock()
		for i, other := range q.consumers {
			if other == c {
				q.consumers = append(q.consumers[:i], q.consumers[i+1:]...)
				break
			}
		}
		c.Closed = true
		delete(p.rq.proxies, c)
		q.mu.Unlock()
		if n, ok := c.Sink.(interface{ ConsumerCancelled(*Consumer, string) }); ok {
			n.ConsumerCancelled(c, c.Tag)
		}
	}
}
