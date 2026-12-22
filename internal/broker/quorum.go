package broker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/cluster"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/raft"
	"github.com/rroblf01/bunnymq/internal/store"
)

// A quorum queue of a cluster is a Raft group of its member nodes, as
// RabbitMQ's are Ra clusters. Every member applies the group's log to a
// qqMachine: the messages the queue holds, with their delivery counts. The
// leader also runs an engine, an ordinary Queue built from that state, which
// delivers to consumers and decides what happens to messages (expiry,
// overflow, delivery limits, dead lettering); each decision is proposed as a
// command (enqueue, settle, return), and a message enters the engine only
// once its enqueue is committed, which is when its publisher is confirmed.
//
// The Queue in the vhost is a front that sends every operation to the
// engine when this node leads the group, and otherwise to a stand-in of the
// queue on the leader's node. When the leader changes, the front's consumers
// move to the new leader without being cancelled. Deliveries are recorded
// in the log too, in the batches that carry settlements, so the new leader
// delivers again, marked redelivered, the messages its predecessor had
// handed out but not seen settled.

// Commands of a quorum queue's log. One log entry holds a batch of them;
// a message's id is its entry's index and its place in the batch.
const (
	qqEnqueue   byte = 'E' // length, entry
	qqSettle    byte = 'S' // count, ids: acknowledged, dropped or dead-lettered
	qqReturn    byte = 'R' // id, acquired, failed: back in the queue
	qqDelivered byte = 'D' // count, ids: handed to a consumer
)

// qqPublishTimeout bounds the wait for a publish to commit.
var qqPublishTimeout = 60 * time.Second

var errQQTimeout = errors.New("quorum queue: the publish did not commit in time")

// qqDefaultSize is RabbitMQ's default quorum queue size
// (quorum_cluster_size).
const qqDefaultSize = 3

// GroupHost runs the Raft groups of a node other than the metadata one;
// the cluster node implements it.
type GroupHost interface {
	StartGroup(spec cluster.GroupSpec) (*raft.Group, error)
	StopGroup(id string, remove bool)
}

func (b *Broker) groupHost() GroupHost {
	h, _ := b.replicator().(GroupHost)
	return h
}

// runningNodes returns the cluster's running nodes, this one first.
func (b *Broker) runningNodes() []string {
	self := b.self()
	out := []string{self}
	if m, ok := b.replicator().(interface{ Running() []string }); ok {
		others := slices.Clone(m.Running())
		slices.Sort(others)
		for _, n := range others {
			if n != self {
				out = append(out, n)
			}
		}
	}
	return out
}

// quorumMembers picks the members of a new quorum queue: this node, which
// leads it, then other running nodes, as many as x-quorum-initial-group-size
// asks (RabbitMQ's default of 3 otherwise).
func (b *Broker) quorumMembers(args model.Table) []string {
	return b.groupMembers(args, "x-quorum-initial-group-size")
}

// streamMembers picks the replicas of a new stream, by x-initial-cluster-size.
func (b *Broker) streamMembers(args model.Table) []string {
	return b.groupMembers(args, "x-initial-cluster-size")
}

func (b *Broker) groupMembers(args model.Table, sizeArg string) []string {
	size := qqDefaultSize
	if n, ok := wholeNumber(args[sizeArg]); ok && n > 0 {
		size = int(n)
	}
	nodes := b.runningNodes()
	return nodes[:min(size, len(nodes))]
}

// ---- the replicated state ------------------------------------------------------

type qqMachine struct {
	mu     sync.Mutex
	msgs   map[uint64]*model.Entry
	engine *Queue
	// Like a classic queue, the state keeps the bodies of a window of
	// messages in memory and pages the others out to page, a store that
	// only frees memory: after a restart the state is rebuilt from the
	// snapshot and the log.
	st            *store.Store
	page          *store.QueueLog
	resident      int
	residentBytes int64
}

func newQQMachine(st *store.Store) *qqMachine {
	return &qqMachine{msgs: map[uint64]*model.Entry{}, st: st}
}

// keepLocked stores an entry, paging its body out beyond the window.
func (m *qqMachine) keepLocked(e model.Entry) {
	e.Loc = 0
	if m.resident >= pageWindow || m.residentBytes+int64(e.Size) > pageWindowBytes {
		if m.page == nil && m.st != nil {
			if log, err := m.st.OpenPaging(); err == nil {
				m.page = log
			} else {
				slog.Warn("cannot create a paging store; keeping quorum queue messages in memory", "error", err)
			}
		}
		if m.page != nil {
			if loc, err := m.page.AppendPaged(e); err == nil {
				e.Loc, e.Message = loc, nil
			}
		}
	}
	if e.Message != nil {
		m.resident++
		m.residentBytes += int64(e.Size)
	}
	m.msgs[e.ID] = &e
}

// dropLocked forgets a settled message.
func (m *qqMachine) dropLocked(id uint64) {
	e := m.msgs[id]
	if e == nil {
		return
	}
	delete(m.msgs, id)
	if e.Message != nil {
		m.resident--
		m.residentBytes -= int64(e.Size)
	} else if m.page != nil {
		m.page.Ack(e.Loc)
	}
}

// bodiesLocked fills in the bodies of paged entries.
func (m *qqMachine) bodiesLocked(entries []model.Entry) error {
	var locs []uint64
	var idx []int
	for i := range entries {
		if entries[i].Message == nil {
			locs = append(locs, entries[i].Loc)
			idx = append(idx, i)
		}
	}
	if len(locs) == 0 {
		return nil
	}
	if m.page == nil {
		return errors.New("quorum queue: paged messages without their store")
	}
	msgs, err := m.page.Read(locs)
	if err != nil {
		return err
	}
	for k, i := range idx {
		entries[i].Message, entries[i].Loc = msgs[k], 0
	}
	return nil
}

func (m *qqMachine) Apply(e raft.Entry) any {
	if e.Type != raft.EntryNormal || len(e.Data) == 0 {
		return nil
	}
	var inserts []model.Entry
	rd := &reader{b: e.Data}
	k := uint64(0)
	m.mu.Lock()
	for len(rd.b) > 0 && !rd.bad {
		switch rd.byte() {
		case qqEnqueue:
			n := rd.uint()
			if rd.bad || n > uint64(len(rd.b)) {
				rd.bad = true
				break
			}
			ent, ok := store.DecodeEntry(rd.b[:n])
			rd.b = rd.b[n:]
			id := e.Index<<16 | k
			k++
			if !ok {
				continue
			}
			ent.ID, ent.Loc = id, 0
			if m.engine != nil {
				inserts = append(inserts, ent)
			}
			m.keepLocked(ent)
		case qqSettle:
			for n := rd.uint(); n > 0 && !rd.bad; n-- {
				m.dropLocked(rd.uint())
			}
		case qqDelivered:
			for n := rd.uint(); n > 0 && !rd.bad; n-- {
				if x := m.msgs[rd.uint()]; x != nil {
					x.Redelivered = true
				}
			}
		case qqReturn:
			id, acquired, failed := rd.uint(), rd.uint(), rd.uint()
			if x := m.msgs[id]; x != nil && !rd.bad {
				x.Acquired, x.Failed, x.Redelivered = uint32(acquired), uint32(failed), true
			}
		default:
			rd.bad = true
		}
	}
	eng := m.engine
	m.mu.Unlock()
	for _, ent := range inserts {
		eng.insertCommitted(ent)
	}
	return nil
}

// qqSnapshotBatch is how many messages a snapshot or a new engine reads
// back from the paging store at once.
const qqSnapshotBatch = 1024

// WriteSnapshot writes the state as a stream: the number of messages, then
// each one, length-prefixed. It runs on the group's goroutine, between
// applies, so no message leaves the paging store meanwhile.
func (m *qqMachine) WriteSnapshot(w io.Writer) error {
	m.mu.Lock()
	entries := m.sortedLocked()
	m.mu.Unlock()
	if _, err := w.Write(binary.AppendUvarint(nil, uint64(len(entries)))); err != nil {
		return err
	}
	var rec []byte
	for i := 0; i < len(entries); i += qqSnapshotBatch {
		batch := entries[i:min(i+qqSnapshotBatch, len(entries))]
		m.mu.Lock()
		err := m.bodiesLocked(batch)
		m.mu.Unlock()
		if err != nil {
			return err
		}
		for j := range batch {
			rec = store.AppendEntry(rec[:0], batch[j])
			if _, err := w.Write(binary.AppendUvarint(nil, uint64(len(rec)))); err != nil {
				return err
			}
			if _, err := w.Write(rec); err != nil {
				return err
			}
			batch[j].Message = nil
		}
	}
	return nil
}

// Snapshot is unused: the group writes snapshots with WriteSnapshot.
func (m *qqMachine) Snapshot() ([]byte, error) {
	var buf bytes.Buffer
	err := m.WriteSnapshot(&buf)
	return buf.Bytes(), err
}

// Restore replaces the state with a snapshot's: its file, or the data of a
// snapshot taken before they were files.
func (m *qqMachine) Restore(s *raft.Snapshot) error {
	var r *bufio.Reader
	if s.File != "" {
		f, err := os.Open(s.File)
		if err != nil {
			return err
		}
		defer f.Close()
		r = bufio.NewReaderSize(f, 1<<20)
	} else {
		r = bufio.NewReader(bytes.NewReader(s.Data))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.page != nil {
		_ = m.page.Destroy()
		m.page = nil
	}
	m.msgs, m.resident, m.residentBytes = map[uint64]*model.Entry{}, 0, 0
	n, err := binary.ReadUvarint(r)
	if err == io.EOF {
		return nil // an empty snapshot
	}
	if err != nil {
		return err
	}
	var rec []byte
	for ; n > 0; n-- {
		l, err := binary.ReadUvarint(r)
		if err != nil {
			return fmt.Errorf("quorum queue snapshot: %w", err)
		}
		if uint64(cap(rec)) < l {
			rec = make([]byte, l)
		}
		rec = rec[:l]
		if _, err := io.ReadFull(r, rec); err != nil {
			return fmt.Errorf("quorum queue snapshot: %w", err)
		}
		if e, ok := store.DecodeEntry(rec); ok {
			m.keepLocked(e)
		}
	}
	return nil
}

// close frees the paging store.
func (m *qqMachine) close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.page != nil {
		_ = m.page.Destroy()
		m.page = nil
	}
}

// snapshotAfter spaces snapshots by twice the queue's length, so that
// writing them costs a bounded amount per command.
func (m *qqMachine) snapshotAfter() uint64 {
	m.mu.Lock()
	n := len(m.msgs)
	m.mu.Unlock()
	return max(4096, 2*uint64(n))
}

func (m *qqMachine) sortedLocked() []model.Entry {
	out := make([]model.Entry, 0, len(m.msgs))
	for _, e := range m.msgs {
		out = append(out, *e)
	}
	slices.SortFunc(out, func(a, b model.Entry) int {
		switch {
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		}
		return 0
	})
	return out
}

// attach builds the engine from the state and has committed enqueues go to
// it from now on. Paged messages are read back in batches, and the engine
// pages them out again beyond its own window.
func (m *qqMachine) attach(build func() *Queue) *Queue {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := build()
	entries := m.sortedLocked()
	for i := 0; i < len(entries); i += qqSnapshotBatch {
		batch := entries[i:min(i+qqSnapshotBatch, len(entries))]
		if err := m.bodiesLocked(batch); err != nil {
			// As a classic queue does, drop what cannot be read back
			// rather than block the queue; the drop is replicated.
			kept := batch[:0]
			for j := range batch {
				if batch[j].Message != nil {
					kept = append(kept, batch[j])
				} else if r, ok := m.readOne(batch[j]); ok {
					kept = append(kept, r)
				} else {
					slog.Error("dropping a quorum queue message that cannot be read from disk", "queue", e.Name, "id", batch[j].ID, "error", err)
					e.qrep.settle(batch[j].ID)
				}
			}
			batch = kept
		}
		e.adopt(batch)
		for j := range batch {
			batch[j].Message = nil
		}
	}
	e.startEngine()
	m.engine = e
	return e
}

// readOne reads back the body of one paged entry.
func (m *qqMachine) readOne(e model.Entry) (model.Entry, bool) {
	one := []model.Entry{e}
	if m.bodiesLocked(one) != nil {
		return e, false
	}
	return one[0], true
}

func (m *qqMachine) detach() {
	m.mu.Lock()
	m.engine = nil
	m.mu.Unlock()
}

// ---- the front -------------------------------------------------------------------

// newQuorumFront makes the vhost's Queue of a replicated quorum queue; it
// holds no messages itself.
func newQuorumFront(v *VHost, name string, c *command, args model.Table) *Queue {
	q := &Queue{Name: name, VHost: v, Durable: c.Durable, Args: args, Owner: c.Owner, Inc: c.Inc, Home: c.Home,
		Opts: parseQueueOptions(args), unacked: map[uint64]model.Entry{}}
	q.cond = sync.NewCond(&q.mu)
	q.levels = make([]fifo, max(q.Opts.MaxPriority, 0)+1)
	q.lastUsed = time.Now()
	return q
}

type quorum struct {
	q       *Queue
	b       *Broker
	id      string
	initial []string
	sm      *qqMachine  // nil on a node that is not a member
	group   *raft.Group // likewise
	kick    chan struct{}
	stop    chan struct{}

	// amu serialises the moves of consumers between targets.
	amu sync.Mutex

	mu        sync.Mutex
	closed    bool
	members   []string
	leader    string
	engine    *Queue
	standin   *Queue
	consumers []*Consumer
	attached  map[*Consumer]*Queue

	// Commands waiting to be proposed, in order, and the publishes they
	// confirm.
	pmu     sync.Mutex
	pbuf    []byte
	pwaits  []*durability
	psettle []uint64
	pdlv    []uint64
	pkick   chan struct{}
	// preferred is the node that declared the queue: a new group's first
	// leader hands over to it, as RabbitMQ places the leader there.
	preferred string
}

func quorumGroupID(vhost, name, inc string) string {
	return "qq\x00" + vhost + "\x00" + name + "\x00" + inc
}

// newQuorum makes q the front of a replicated quorum queue, starting this
// node's member of its group when it is one. lead makes this node stand for
// leader at once, as the declaring node does.
func newQuorum(b *Broker, q *Queue, members, initial []string, lead bool) *quorum {
	qf := &quorum{q: q, b: b, id: quorumGroupID(q.VHost.Name, q.Name, q.Inc), members: slices.Clone(members),
		initial: slices.Clone(initial), kick: make(chan struct{}, 1), stop: make(chan struct{}),
		pkick: make(chan struct{}, 1), attached: map[*Consumer]*Queue{}, leader: q.Home, preferred: q.Home}
	q.qq = qf
	if slices.Contains(members, b.self()) {
		qf.startMember()
		if lead && qf.group != nil {
			_ = qf.group.Campaign(context.Background())
		}
	}
	go qf.reconciler()
	qf.wake()
	return qf
}

// startMember starts this node's member of the group. A node the queue was
// declared with starts from the initial membership; one added later starts
// empty and is brought up to date by the leader.
func (qf *quorum) startMember() {
	h := qf.b.groupHost()
	if h == nil {
		return
	}
	sm := newQQMachine(qf.b.store)
	spec := cluster.GroupSpec{ID: qf.id, StateMachine: sm, SnapshotAfter: sm.snapshotAfter,
		OnStatus: func(raft.Status) { qf.wake() }}
	if slices.Contains(qf.initial, qf.b.self()) {
		spec.Members = qf.initial
	}
	g, err := h.StartGroup(spec)
	if err != nil {
		slog.Warn("cannot start the quorum queue's member", "queue", qf.q.Name, "error", err)
		return
	}
	qf.mu.Lock()
	qf.sm, qf.group = sm, g
	qf.mu.Unlock()
	go qf.proposer(g)
}

// member returns this node's member of the group, if it has one.
func (qf *quorum) member() (*raft.Group, *qqMachine) {
	qf.mu.Lock()
	defer qf.mu.Unlock()
	return qf.group, qf.sm
}

func (qf *quorum) memberList() []string {
	qf.mu.Lock()
	defer qf.mu.Unlock()
	return slices.Clone(qf.members)
}

// setMembers follows a change of the queue's members: this node starts or
// stops its member.
func (qf *quorum) setMembers(members []string) {
	self := qf.b.self()
	qf.mu.Lock()
	if qf.closed || slices.Equal(qf.members, members) {
		qf.mu.Unlock()
		return
	}
	qf.members = slices.Clone(members)
	was := qf.group != nil
	qf.mu.Unlock()
	now := slices.Contains(members, self)
	switch {
	case now && !was:
		qf.startMember()
	case !now && was:
		go qf.leave()
	}
	qf.wake()
}

// leave stops this node's member, which the queue no longer has, and
// deletes its state.
func (qf *quorum) leave() {
	qf.amu.Lock()
	qf.mu.Lock()
	g, engine := qf.group, qf.engine
	qf.group, qf.engine = nil, nil
	sm := qf.sm
	qf.sm = nil
	qf.mu.Unlock()
	qf.amu.Unlock()
	if engine != nil {
		sm.detach()
		engine.closeQuiet()
	}
	if g != nil {
		if h := qf.b.groupHost(); h != nil {
			h.StopGroup(qf.id, true)
		}
		sm.close()
	}
	qf.wake()
}

func (qf *quorum) wake() {
	select {
	case qf.kick <- struct{}{}:
	default:
	}
}

// Leader returns the node leading the queue, as this node knows it.
func (qf *quorum) leaderNode() string {
	if g, _ := qf.member(); g != nil {
		if l := g.Leader(); l != "" {
			return l
		}
	}
	qf.q.mu.Lock()
	defer qf.q.mu.Unlock()
	return qf.q.Home
}

func (qf *quorum) reconciler() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-qf.stop:
			return
		case <-qf.kick:
		case <-t.C:
		}
		qf.reconcile()
	}
}

// reconcile follows the leader: it builds or drops the engine, points the
// stand-in at the leader's node and moves the consumers to the target.
func (qf *quorum) reconcile() {
	qf.amu.Lock()
	defer qf.amu.Unlock()
	self := qf.b.self()
	leader := qf.leaderNode()
	g, sm := qf.member()
	if g != nil {
		st := g.Status()
		if st.Role == raft.Leader {
			leader = self
		} else if leader == self {
			leader = st.Leader
		}
	}
	qf.mu.Lock()
	if qf.closed {
		qf.mu.Unlock()
		return
	}
	oldEngine, oldStandin := qf.engine, qf.standin
	qf.leader = leader
	qf.mu.Unlock()

	var engine, standin *Queue = oldEngine, oldStandin
	if leader == self && sm != nil {
		if engine == nil {
			engine = sm.attach(qf.buildEngine)
			go qf.announce()
			go qf.handOver()
		}
	} else if engine != nil {
		if engine.qrep != nil && sm != nil {
			sm.detach()
		}
		engine.closeQuiet()
		engine = nil
	}
	r := qf.b.remoteLink()
	switch {
	case leader == "" || leader == self || r == nil:
		standin = nil
	case standin == nil || standin.Home != leader:
		o := qf.q
		standin = newRemoteQueue(o.VHost, r, o.Name, leader, o.Durable, false, false, o.Args, "")
		standin.Inc = o.Inc
		standin.remote.front = qf
	}
	if oldStandin != nil && oldStandin != standin {
		oldStandin.remote.closeQuiet(oldStandin)
	}
	target := engine
	if target == nil {
		target = standin
	}
	qf.mu.Lock()
	qf.engine, qf.standin = engine, standin
	consumers := slices.Clone(qf.consumers)
	qf.mu.Unlock()
	for _, c := range consumers {
		qf.mu.Lock()
		cur := qf.attached[c]
		qf.mu.Unlock()
		if cur == target && (cur == nil || (!cur.Closed() && cur.serves(c))) {
			continue
		}
		qf.mu.Lock()
		delete(qf.attached, c)
		qf.mu.Unlock()
		if cur != nil && !cur.Closed() {
			cur.detachQuiet(c)
		}
		resetInFlight(c)
		if target == nil {
			continue
		}
		if err := target.AddConsumer(c); err == nil {
			qf.mu.Lock()
			qf.attached[c] = target
			qf.mu.Unlock()
		}
	}
}

// serves reports whether a consumer is attached to the queue: a stand-in
// loses its proxies when the leader's node goes down.
func (q *Queue) serves(c *Consumer) bool {
	if q.remote == nil {
		return true
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.remote.proxies[c] != nil
}

func resetInFlight(c *Consumer) {
	if c.Queue != nil {
		c.Queue.mu.Lock()
		c.InFlight = 0
		c.Queue.mu.Unlock()
	}
}

// announce records this node as the queue's leader in the metadata, so
// that nodes outside the group find it.
func (qf *quorum) announce() {
	q := qf.q
	for range 10 {
		select {
		case <-qf.stop:
			return
		default:
		}
		qf.mu.Lock()
		still := qf.engine != nil
		qf.mu.Unlock()
		if !still {
			return
		}
		if q.homeNode() == qf.b.self() {
			return
		}
		if qf.b.exec(&command{Op: opQueueLeader, Actor: quiet(InternalActor), VHost: q.VHost.Name, Name: q.Name,
			Inc: q.Inc, Home: qf.b.self()}) == nil {
			return
		}
		time.Sleep(time.Second)
	}
}

// handOver passes the leadership of a new group to the node that declared
// the queue, when another member won the first election.
func (qf *quorum) handOver() {
	to := qf.preferred
	g, _ := qf.member()
	if to == "" || to == qf.b.self() || !slices.Contains(qf.memberList(), to) || g == nil {
		return
	}
	if st := g.Status(); st.LastIndex > 2 {
		return
	}
	if r := qf.b.remoteLink(); r == nil || !r.p.Connected(to) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = g.TransferLeadership(ctx, to)
}

func (q *Queue) homeNode() string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.Home
}

// buildEngine makes the leader's queue, empty: attach fills it from the
// replicated messages and starts it.
func (qf *quorum) buildEngine() *Queue {
	o := qf.q
	o.mu.Lock()
	e := &Queue{Name: o.Name, VHost: o.VHost, Durable: true, Args: o.Args, Opts: o.Opts, Home: qf.b.self(),
		Inc: o.Inc, unacked: map[uint64]model.Entry{}, qrep: qf,
		policy: o.policy, opPolicy: o.opPolicy, policyDef: o.policyDef, stats: o.stats}
	o.mu.Unlock()
	e.cond = sync.NewCond(&e.mu)
	e.levels = make([]fifo, max(e.Opts.MaxPriority, 0)+1)
	return e
}

// adopt adds replicated messages to an engine being built, paging out
// those beyond its window.
func (q *Queue) adopt(entries []model.Entry) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, ent := range entries {
		ent.Loc = 0
		if q.shouldPageLocked(int64(ent.Size)) {
			q.pageOutLocked(&ent)
		} else {
			q.resident++
			q.residentBytes += int64(ent.Size)
		}
		q.insertLocked(ent)
		q.bytes += int64(ent.Size)
	}
}

// startEngine starts an engine attach has filled.
func (q *Queue) startEngine() {
	q.mu.Lock()
	q.lastUsed = time.Now()
	q.armIdleLocked()
	q.scheduleExpiryLocked()
	q.mu.Unlock()
	go q.dispatchLoop()
}

// target returns where operations go: the engine, the stand-in, or nil
// while no leader is known.
func (qf *quorum) target() *Queue {
	qf.mu.Lock()
	defer qf.mu.Unlock()
	if qf.engine != nil {
		return qf.engine
	}
	return qf.standin
}

// waitTarget waits a moment for a leader.
func (qf *quorum) waitTarget(d time.Duration) *Queue {
	deadline := time.Now().Add(d)
	for {
		if t := qf.target(); t != nil {
			return t
		}
		if time.Now().After(deadline) {
			return nil
		}
		qf.wake()
		time.Sleep(20 * time.Millisecond)
	}
}

// targets returns the engine and stand-in, those there are.
func (qf *quorum) targets() []*Queue {
	qf.mu.Lock()
	defer qf.mu.Unlock()
	var out []*Queue
	for _, t := range []*Queue{qf.engine, qf.standin} {
		if t != nil {
			out = append(out, t)
		}
	}
	return out
}

func (qf *quorum) engineQueue() *Queue {
	qf.mu.Lock()
	defer qf.mu.Unlock()
	return qf.engine
}

// available reports whether the queue can be used now.
func (qf *quorum) available() bool {
	t := qf.waitTarget(5 * time.Second)
	if t == nil {
		return false
	}
	return t.remote == nil || t.remote.available()
}

func (qf *quorum) running() bool {
	t := qf.target()
	return t != nil && (t.remote == nil || qf.b.remoteLink().p.Connected(t.Home))
}

func (qf *quorum) offer(e model.Entry, d *durability) (bool, *Error) {
	t := qf.waitTarget(5 * time.Second)
	if t == nil {
		return false, nil
	}
	return t.offer(e, d)
}

func (qf *quorum) addConsumer(c *Consumer) *Error {
	qf.amu.Lock()
	defer qf.amu.Unlock()
	qf.mu.Lock()
	if qf.closed {
		qf.mu.Unlock()
		return errf(CodeNotFound, "queue %q is closed", qf.q.Name)
	}
	for _, other := range qf.consumers {
		if other.Tag == c.Tag {
			qf.mu.Unlock()
			return errf(CodePreconditionFail, "consumer tag %q already in use", c.Tag)
		}
	}
	target := qf.engine
	if target == nil {
		target = qf.standin
	}
	qf.mu.Unlock()
	if target != nil {
		if err := target.AddConsumer(c); err != nil {
			if err.Code != CodeNotFound {
				return err
			}
			// The leader is unreachable: the consumer waits for the next.
			target = nil
		}
	}
	qf.mu.Lock()
	qf.consumers = append(qf.consumers, c)
	if target != nil {
		qf.attached[c] = target
	}
	qf.mu.Unlock()
	qf.q.mu.Lock()
	qf.q.hadConsumers = true
	qf.q.mu.Unlock()
	return nil
}

func (qf *quorum) removeConsumer(c *Consumer) {
	qf.amu.Lock()
	qf.mu.Lock()
	for i, other := range qf.consumers {
		if other == c {
			qf.consumers = append(qf.consumers[:i], qf.consumers[i+1:]...)
			break
		}
	}
	t := qf.attached[c]
	delete(qf.attached, c)
	qf.mu.Unlock()
	qf.amu.Unlock()
	if t != nil {
		t.RemoveConsumer(c)
	}
	c.Closed = true
}

// targetOf returns where a consumer's settlements go.
func (qf *quorum) targetOf(c *Consumer) *Queue {
	if c == nil {
		return qf.target()
	}
	qf.mu.Lock()
	defer qf.mu.Unlock()
	if t := qf.attached[c]; t != nil {
		return t
	}
	if qf.engine != nil {
		return qf.engine
	}
	return qf.standin
}

func (qf *quorum) localConsumers() []*Consumer {
	qf.mu.Lock()
	defer qf.mu.Unlock()
	return slices.Clone(qf.consumers)
}

// close stops the front: consumers are cancelled. With remove, as the
// queue is deleted, the member's state is deleted too; otherwise, as the
// node shuts down, it is kept for the next start.
func (qf *quorum) close(remove bool) {
	qf.amu.Lock()
	qf.mu.Lock()
	if qf.closed {
		qf.mu.Unlock()
		qf.amu.Unlock()
		return
	}
	qf.closed = true
	close(qf.stop)
	engine, standin := qf.engine, qf.standin
	qf.engine, qf.standin = nil, nil
	group, sm := qf.group, qf.sm
	consumers := qf.consumers
	qf.consumers = nil
	qf.mu.Unlock()
	qf.amu.Unlock()
	if engine != nil {
		sm.detach()
		engine.closeQuiet()
	}
	if standin != nil {
		standin.remote.closeQuiet(standin)
	}
	for _, c := range consumers {
		c.Closed = true
		if n, ok := c.Sink.(interface{ ConsumerCancelled(*Consumer, string) }); ok {
			n.ConsumerCancelled(c, c.Tag)
		}
	}
	if group != nil {
		if h := qf.b.groupHost(); h != nil {
			if remove {
				go func() {
					h.StopGroup(qf.id, true)
					sm.close()
				}()
			} else {
				h.StopGroup(qf.id, false)
				sm.close()
			}
		}
	}
}

// ---- proposing ---------------------------------------------------------------------

func (qf *quorum) signal() {
	select {
	case qf.pkick <- struct{}{}:
	default:
	}
}

// enqueue proposes a message; d, when set, is released once it is
// committed, or rejected if it cannot be.
func (qf *quorum) enqueue(e model.Entry, d *durability) {
	rec := store.AppendEntry(nil, e)
	qf.pmu.Lock()
	qf.pbuf = append(binary.AppendUvarint(append(qf.pbuf, qqEnqueue), uint64(len(rec))), rec...)
	if d != nil {
		d.add()
	}
	qf.pwaits = append(qf.pwaits, d)
	qf.pmu.Unlock()
	qf.signal()
}

func (qf *quorum) settle(id uint64) {
	qf.pmu.Lock()
	qf.psettle = append(qf.psettle, id)
	qf.pmu.Unlock()
	qf.signal()
}

func (qf *quorum) delivered(id uint64) {
	qf.pmu.Lock()
	qf.pdlv = append(qf.pdlv, id)
	qf.pmu.Unlock()
	qf.signal()
}

func (qf *quorum) settleAll(ids []uint64) {
	if len(ids) == 0 {
		return
	}
	qf.pmu.Lock()
	qf.psettle = append(qf.psettle, ids...)
	qf.pmu.Unlock()
	qf.signal()
}

func (qf *quorum) returned(id uint64, acquired, failed uint32) {
	qf.pmu.Lock()
	b := append(qf.pbuf, qqReturn)
	b = binary.AppendUvarint(b, id)
	b = binary.AppendUvarint(b, uint64(acquired))
	qf.pbuf = binary.AppendUvarint(b, uint64(failed))
	qf.pmu.Unlock()
	qf.signal()
}

func appendIDs(b []byte, op byte, ids []uint64) []byte {
	if len(ids) == 0 {
		return b
	}
	b = binary.AppendUvarint(append(b, op), uint64(len(ids)))
	for _, id := range ids {
		b = binary.AppendUvarint(b, id)
	}
	return b
}

// proposer hands the waiting commands to the group, a batch at a time, in
// the order they came.
func (qf *quorum) proposer(g *raft.Group) {
	for {
		select {
		case <-qf.pkick:
		case <-g.Done():
			return
		case <-qf.stop:
			qf.pmu.Lock()
			waits := qf.pwaits
			qf.pbuf, qf.pwaits, qf.psettle, qf.pdlv = nil, nil, nil, nil
			qf.pmu.Unlock()
			for _, d := range waits {
				if d != nil {
					d.reject()
					d.release()
				}
			}
			return
		}
		qf.pmu.Lock()
		// Deliveries go before settlements: a message delivered and settled
		// in one batch is gone either way.
		data := appendIDs(appendIDs(qf.pbuf, qqDelivered, qf.pdlv), qqSettle, qf.psettle)
		waits := qf.pwaits
		qf.pbuf, qf.pwaits, qf.psettle, qf.pdlv = nil, nil, nil, nil
		qf.pmu.Unlock()
		if len(data) == 0 {
			continue
		}
		var once sync.Once
		finish := func(err error) {
			once.Do(func() {
				for _, d := range waits {
					if d == nil {
						continue
					}
					if err != nil {
						d.reject()
					}
					d.release()
				}
			})
		}
		if len(waits) > 0 {
			// Without a majority nothing commits: RabbitMQ nacks such
			// publishes after a minute.
			timer := time.AfterFunc(qqPublishTimeout, func() { finish(errQQTimeout) })
			g.ProposeAsync(data, func(_ raft.Result, err error) {
				timer.Stop()
				finish(err)
			})
		} else {
			g.ProposeAsync(data, func(raft.Result, error) {})
		}
	}
}

// QuorumNodes returns a replicated quorum queue's leader, its members and
// those of them that are running; ok is false for any other queue.
func (q *Queue) QuorumNodes() (leader string, members, online []string, ok bool) {
	qf := q.qq
	if qf == nil {
		return "", nil, nil, false
	}
	qf.mu.Lock()
	leader = qf.leader
	qf.mu.Unlock()
	members = qf.memberList()
	slices.Sort(members)
	r := qf.b.remoteLink()
	for _, m := range members {
		if m == qf.b.self() || r != nil && r.p.Connected(m) {
			online = append(online, m)
		}
	}
	return leader, members, online, true
}

// ---- metadata ----------------------------------------------------------------------

// applyQueueLeader records the node leading a quorum queue.
func applyQueueLeader(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	q, ok := v.Queue(c.Name)
	if !ok || q.Inc != c.Inc || q.qq == nil {
		return nil
	}
	q.mu.Lock()
	q.Home = c.Home
	q.mu.Unlock()
	q.qq.wake()
	return nil
}
