package broker

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/cluster"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/raft"
	"github.com/rroblf01/bunnymq/internal/store"
)

// A replicated stream is a Raft group whose members each keep the stream's
// log (see docs/design/v2.3-replicated-streams.md). The entries are
// publishes and stored offsets; applying them writes the same chunks on every
// member. Consumers read the local log on any member.

const (
	stBatch  byte = 'B' // ts, count, then per message: flags, filter, ref, seq, record
	stOffset byte = 'O' // ts, ref, offset
)

const (
	stHasFilter byte = 1
	stHasRef    byte = 2
)

// mStreamPub is the call to a stream's leader to propose an entry:
// vhost, queue, incarnation, entry. The answer is the outcome of each message.
const mStreamPub = "q.stream.pub"

var streamPublishTimeout = 60 * time.Second

var errStreamTimeout = errors.New("stream: the publish did not commit in time")

// maxStreamBatch bounds the messages one entry carries.
const (
	maxStreamBatchBytes = 1 << 20
	maxStreamBatchItems = 2000
)

// streamPub is a publish or a stored offset waiting to be proposed.
type streamPub struct {
	msg    *model.Message
	filter string
	ref    string
	seq    uint64 // a stored offset's value for an offset
	offset bool
	// done is told, once the entry commits, what became of the message (an
	// ItemStored, ItemDup or ItemRejected) or why it could not be written.
	done func(out byte, err error)
}

func encodeStreamBatch(ts time.Time, pubs []*streamPub) []byte {
	b := make([]byte, 0, 64)
	b = append(b, stBatch)
	b = binary.BigEndian.AppendUint64(b, uint64(ts.UnixMilli()))
	b = binary.AppendUvarint(b, uint64(len(pubs)))
	for _, p := range pubs {
		var flags byte
		if p.filter != "" {
			flags |= stHasFilter
		}
		if p.ref != "" {
			flags |= stHasRef
		}
		b = append(b, flags)
		if flags&stHasFilter != 0 {
			b = binary.AppendUvarint(b, uint64(len(p.filter)))
			b = append(b, p.filter...)
		}
		if flags&stHasRef != 0 {
			b = binary.AppendUvarint(b, uint64(len(p.ref)))
			b = append(b, p.ref...)
			b = binary.AppendUvarint(b, p.seq)
		}
		rec := store.AppendEntry(nil, model.Entry{Message: p.msg})
		b = binary.AppendUvarint(b, uint64(len(rec)))
		b = append(b, rec...)
	}
	return b
}

func encodeStreamOffset(ts time.Time, ref string, offset uint64) []byte {
	b := []byte{stOffset}
	b = binary.BigEndian.AppendUint64(b, uint64(ts.UnixMilli()))
	b = binary.AppendUvarint(b, uint64(len(ref)))
	b = append(b, ref...)
	return binary.AppendUvarint(b, offset)
}

// ---- the state machine -------------------------------------------------------

type streamMachine struct {
	q   *Queue
	log *store.StreamLog
}

func (m *streamMachine) Apply(e raft.Entry) any {
	if e.Type != raft.EntryNormal || len(e.Data) < 9 {
		return nil
	}
	ts := time.UnixMilli(int64(binary.BigEndian.Uint64(e.Data[1:9])))
	rd := &reader{b: e.Data[9:]}
	switch e.Data[0] {
	case stBatch:
		n := rd.uint()
		items := make([]store.StreamItem, 0, min(n, 4096))
		for ; n > 0 && !rd.bad; n-- {
			flags := rd.byte()
			var it store.StreamItem
			if flags&stHasFilter != 0 {
				it.Filter = rd.string()
			}
			if flags&stHasRef != 0 {
				it.Ref = rd.string()
				it.Seq = rd.uint()
			}
			l := rd.uint()
			if rd.bad || l > uint64(len(rd.b)) {
				rd.bad = true
				break
			}
			ent, ok := store.DecodeEntry(rd.b[:l])
			rd.b = rd.b[l:]
			if !ok {
				rd.bad = true
				break
			}
			it.Message = ent.Message
			items = append(items, it)
		}
		if rd.bad {
			slog.Error("bad stream entry", "queue", m.q.Name, "index", e.Index)
			return nil
		}
		out, err := m.log.ApplyBatch(e.Index, ts, items)
		if err != nil {
			slog.Error("cannot write to stream", "queue", m.q.Name, "vhost", m.q.VHost.Name, "error", err)
			return nil
		}
		stored := 0
		for _, o := range out {
			if o == store.ItemStored {
				stored++
			}
		}
		if stored > 0 {
			m.q.mu.Lock()
			m.q.stats.Publish += uint64(stored)
			m.q.mu.Unlock()
		}
		return out
	case stOffset:
		ref := rd.string()
		offset := rd.uint()
		if rd.bad {
			return nil
		}
		if err := m.log.StoreOffsetAt(e.Index, ts, ref, offset); err != nil {
			slog.Error("cannot store a stream offset", "queue", m.q.Name, "error", err)
		}
	}
	return nil
}

// WriteSnapshot writes the snapshot's description: the segments of the log,
// which stay hard-linked in a directory of their own.
func (m *streamMachine) WriteSnapshot(w io.Writer) error {
	cp, err := m.log.Checkpoint()
	if err != nil {
		return err
	}
	m.log.DropCheckpointsBefore(cp.Index)
	return json.NewEncoder(w).Encode(cp)
}

func (m *streamMachine) Snapshot() ([]byte, error) {
	var b bytes.Buffer
	if err := m.WriteSnapshot(&b); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// snapshotAfter spaces the snapshots by the stream's size, as a snapshot
// links its segments.
func (m *streamMachine) snapshotAfter() uint64 {
	_, _, n := m.log.Bounds()
	return max(streamSnapshotMin, uint64(n)/2)
}

// streamSnapshotMin is the fewest entries between snapshots of a stream.
var streamSnapshotMin uint64 = 4096

// containerMagic starts the image a member far behind is sent: the
// checkpoint's description and then its files, one after the other.
var containerMagic = []byte("BSC1")

// Restore installs a snapshot. One this member made, or an image already
// installed, needs nothing: the log is ahead of it. An image from the leader
// replaces the log.
func (m *streamMachine) Restore(s *raft.Snapshot) error {
	var r io.Reader
	if s.File != "" {
		f, err := os.Open(s.File)
		if err != nil {
			return err
		}
		defer f.Close()
		r = f
	} else {
		r = bytes.NewReader(s.Data)
	}
	head := make([]byte, len(containerMagic))
	n, err := io.ReadFull(r, head)
	if n == 0 {
		return nil // an image installed before, and emptied
	}
	if err != nil && err != io.ErrUnexpectedEOF {
		return err
	}
	if !bytes.Equal(head, containerMagic) {
		// A description of this member's own log.
		var cp store.Checkpoint
		rest, _ := io.ReadAll(r)
		if err := json.Unmarshal(append(head[:n:n], rest...), &cp); err != nil {
			return fmt.Errorf("stream snapshot: %w", err)
		}
		if m.log.LastRaftIndex() < cp.Index {
			return fmt.Errorf("stream log is at %d, behind its snapshot at %d", m.log.LastRaftIndex(), cp.Index)
		}
		return nil
	}
	var l [4]byte
	if _, err := io.ReadFull(r, l[:]); err != nil {
		return err
	}
	desc := make([]byte, binary.BigEndian.Uint32(l[:]))
	if _, err := io.ReadFull(r, desc); err != nil {
		return err
	}
	var cp store.Checkpoint
	if err := json.Unmarshal(desc, &cp); err != nil {
		return err
	}
	dir := filepath.Join(m.log.Dir(), ".incoming")
	_ = os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, f := range cp.Files {
		out, err := os.Create(filepath.Join(dir, f.Name))
		if err != nil {
			return err
		}
		if _, err := io.CopyN(out, r, f.Size); err != nil {
			out.Close()
			return fmt.Errorf("stream snapshot: %w", err)
		}
		if err := out.Close(); err != nil {
			return err
		}
	}
	if err := m.log.ReplaceFrom(dir, &cp); err != nil {
		return err
	}
	_ = os.RemoveAll(dir)
	if s.File != "" {
		_ = os.Truncate(s.File, 0) // the log has it now
	}
	return nil
}

// ---- the snapshot image a member far behind is sent ----------------------

// openStreamSnapshot opens the image for a snapshot file: its description
// followed by the files of its checkpoint, read from where they are linked.
func (b *Broker) openStreamSnapshot(l *store.StreamLog) func(string) (cluster.SnapshotFile, error) {
	return func(path string) (cluster.SnapshotFile, error) {
		desc, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var cp store.Checkpoint
		if err := json.Unmarshal(desc, &cp); err != nil {
			return nil, err
		}
		dir := l.CheckpointDir(cp.Index)
		c := &containerFile{}
		c.header = append(c.header, containerMagic...)
		c.header = binary.BigEndian.AppendUint32(c.header, uint32(len(bytes.TrimSpace(desc))))
		c.header = append(c.header, bytes.TrimSpace(desc)...)
		c.total = int64(len(c.header))
		for _, f := range cp.Files {
			file, err := os.Open(filepath.Join(dir, f.Name))
			if err != nil {
				c.Close()
				return nil, err
			}
			// Open files stay readable if the snapshot is replaced meanwhile.
			c.files = append(c.files, file)
			c.sizes = append(c.sizes, f.Size)
			c.total += f.Size
		}
		return c, nil
	}
}

type containerFile struct {
	header []byte
	files  []*os.File
	sizes  []int64
	total  int64
}

func (c *containerFile) Size() int64 { return c.total }

func (c *containerFile) Close() error {
	for _, f := range c.files {
		f.Close()
	}
	return nil
}

func (c *containerFile) ReadAt(p []byte, off int64) (int, error) {
	n := 0
	for n < len(p) && off < c.total {
		var k int
		var err error
		switch pos := off; {
		case pos < int64(len(c.header)):
			k = copy(p[n:], c.header[pos:])
		default:
			pos -= int64(len(c.header))
			i := 0
			for i < len(c.files) && pos >= c.sizes[i] {
				pos -= c.sizes[i]
				i++
			}
			if i == len(c.files) {
				return n, io.EOF
			}
			want := min(int64(len(p)-n), c.sizes[i]-pos)
			k, err = c.files[i].ReadAt(p[n:n+int(want)], pos)
			if err == io.EOF && k == int(want) {
				err = nil
			}
		}
		n += k
		off += int64(k)
		if err != nil {
			return n, err
		}
		if k == 0 {
			break
		}
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// ---- the group ----------------------------------------------------------------

type streamGroup struct {
	q       *Queue
	b       *Broker
	id      string
	initial []string
	stop    chan struct{}
	kick    chan struct{}

	mu      sync.Mutex
	closed  bool
	members []string
	group   *raft.Group
	sm      *streamMachine
	leader  string

	pmu     sync.Mutex
	pending []*streamPub
	pkick   chan struct{}
}

func streamGroupID(vhost, name, inc string) string {
	return "st\x00" + vhost + "\x00" + name + "\x00" + inc
}

// newStreamGroup makes q, a stream queue with its local log, a member of the
// stream's group when this node is one. lead makes this node stand for
// leader at once, as the declaring node does.
func newStreamGroup(b *Broker, q *Queue, members, initial []string, lead bool) *streamGroup {
	sg := &streamGroup{q: q, b: b, id: streamGroupID(q.VHost.Name, q.Name, q.Inc), members: slices.Clone(members),
		initial: slices.Clone(initial), stop: make(chan struct{}), kick: make(chan struct{}, 1),
		pkick: make(chan struct{}, 1), leader: q.Home}
	q.stream.rep = sg
	if slices.Contains(members, b.self()) {
		sg.startMember()
		if lead && sg.group != nil {
			_ = sg.group.Campaign(context.Background())
		}
	}
	return sg
}

func (sg *streamGroup) startMember() {
	h := sg.b.groupHost()
	if h == nil {
		return
	}
	sm := &streamMachine{q: sg.q, log: sg.q.stream.log}
	spec := cluster.GroupSpec{ID: sg.id, StateMachine: sm, SnapshotAfter: sm.snapshotAfter,
		OpenSnapshot: sg.b.openStreamSnapshot(sm.log), OnStatus: func(raft.Status) {}}
	if slices.Contains(sg.initial, sg.b.self()) {
		spec.Members = sg.initial
	}
	g, err := h.StartGroup(spec)
	if err != nil {
		slog.Warn("cannot start the stream's member", "stream", sg.q.Name, "error", err)
		return
	}
	sg.mu.Lock()
	sg.sm, sg.group = sm, g
	sg.mu.Unlock()
	go sg.proposer(g)
}

func (sg *streamGroup) member() *raft.Group {
	sg.mu.Lock()
	defer sg.mu.Unlock()
	return sg.group
}

func (sg *streamGroup) memberList() []string {
	sg.mu.Lock()
	defer sg.mu.Unlock()
	return slices.Clone(sg.members)
}

// leaderNode returns the node leading the stream, as this node knows it.
func (sg *streamGroup) leaderNode() string {
	if g := sg.member(); g != nil {
		if l := g.Leader(); l != "" {
			return l
		}
	}
	sg.q.mu.Lock()
	defer sg.q.mu.Unlock()
	return sg.q.Home
}

// ReplicaNodes returns a replicated stream's leader, its replicas and those
// of them that are running; ok is false for any other queue.
func (q *Queue) ReplicaNodes() (leader string, members, online []string, ok bool) {
	if q.stream == nil || q.stream.rep == nil {
		return "", nil, nil, false
	}
	sg := q.stream.rep
	leader = sg.leaderNode()
	members = sg.memberList()
	slices.Sort(members)
	r := sg.b.remoteLink()
	for _, m := range members {
		if m == sg.b.self() || r != nil && r.p.Connected(m) {
			online = append(online, m)
		}
	}
	return leader, members, online, true
}

// available reports whether publishes can be accepted: a member needs a
// leader that is known.
func (sg *streamGroup) available() bool { return sg.leaderNode() != "" }

func (sg *streamGroup) signal() {
	select {
	case sg.pkick <- struct{}{}:
	default:
	}
}

// publish queues a message for the group; its done runs when it commits.
func (sg *streamGroup) publish(p *streamPub) {
	sg.pmu.Lock()
	sg.pending = append(sg.pending, p)
	sg.pmu.Unlock()
	sg.signal()
}

// proposer hands the waiting publishes to the leader, a batch at a time and
// in order: this node's group when it leads, else the leader's node.
func (sg *streamGroup) proposer(g *raft.Group) {
	for {
		select {
		case <-sg.pkick:
		case <-g.Done():
			sg.failAll(raft.ErrStopped)
			return
		case <-sg.stop:
			sg.failAll(raft.ErrStopped)
			return
		}
		for {
			sg.pmu.Lock()
			batch := sg.takeBatchLocked()
			sg.pmu.Unlock()
			if len(batch) == 0 {
				break
			}
			sg.send(g, batch)
		}
	}
}

func (sg *streamGroup) failAll(err error) {
	sg.pmu.Lock()
	waits := sg.pending
	sg.pending = nil
	sg.pmu.Unlock()
	for _, p := range waits {
		if p.done != nil {
			p.done(0, err)
		}
	}
}

// takeBatchLocked removes the next entry's worth of publishes: a run of
// messages, or one stored offset.
func (sg *streamGroup) takeBatchLocked() []*streamPub {
	if len(sg.pending) == 0 {
		return nil
	}
	if sg.pending[0].offset {
		b := sg.pending[:1:1]
		sg.pending = sg.pending[1:]
		return b
	}
	size, n := 0, 0
	for n < len(sg.pending) && !sg.pending[n].offset && n < maxStreamBatchItems {
		sz := len(sg.pending[n].msg.Body) + 256
		if n > 0 && size+sz > maxStreamBatchBytes {
			break
		}
		size += sz
		n++
	}
	b := sg.pending[:n:n]
	sg.pending = sg.pending[n:]
	return b
}

func (sg *streamGroup) encode(batch []*streamPub) []byte {
	if batch[0].offset {
		return encodeStreamOffset(time.Now(), batch[0].ref, batch[0].seq)
	}
	return encodeStreamBatch(time.Now(), batch)
}

func finishPubs(batch []*streamPub, out []byte, err error) {
	for i, p := range batch {
		if p.done == nil {
			continue
		}
		switch {
		case err != nil:
			p.done(0, err)
		case i < len(out):
			p.done(out[i], nil)
		default:
			p.done(store.ItemStored, nil) // an offset: no outcome
		}
	}
}

// send proposes a batch on the leader, here or on its node. The leader's
// answer says what became of each message.
func (sg *streamGroup) send(g *raft.Group, batch []*streamPub) {
	data := sg.encode(batch)
	deadline := time.Now().Add(streamPublishTimeout)
	for {
		select {
		case <-sg.stop:
			finishPubs(batch, nil, raft.ErrStopped)
			return
		default:
		}
		var out []byte
		var err error
		if g.Status().Role == raft.Leader {
			// Several batches go in flight: Raft keeps their order.
			g.ProposeAsync(data, func(res raft.Result, perr error) {
				out, _ := res.Value.([]byte)
				if perr != nil && errors.Is(perr, raft.ErrNotLeader) {
					// Leadership moved meanwhile: try again until it commits.
					go sg.resend(g, batch, data, deadline)
					return
				}
				finishPubs(batch, out, perr)
			})
			return
		}
		out, err = sg.forward(data)
		if err == nil {
			finishPubs(batch, out, nil)
			return
		}
		if time.Now().After(deadline) {
			finishPubs(batch, nil, fmt.Errorf("%w: %v", errStreamTimeout, err))
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// resend retries a batch whose leader went away, until it commits.
func (sg *streamGroup) resend(g *raft.Group, batch []*streamPub, data []byte, deadline time.Time) {
	for time.Now().Before(deadline) {
		select {
		case <-sg.stop:
			finishPubs(batch, nil, raft.ErrStopped)
			return
		default:
		}
		var out []byte
		var err error
		if g.Status().Role == raft.Leader {
			ctx, cancel := context.WithTimeout(context.Background(), time.Until(deadline))
			var res raft.Result
			res, err = g.Propose(ctx, data)
			cancel()
			out, _ = res.Value.([]byte)
		} else {
			out, err = sg.forward(data)
		}
		if err == nil {
			finishPubs(batch, out, nil)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	finishPubs(batch, nil, errStreamTimeout)
}

// forward asks the leader's node to propose an entry.
func (sg *streamGroup) forward(data []byte) ([]byte, error) {
	leader := sg.leaderNode()
	r := sg.b.remoteLink()
	if leader == "" || leader == sg.b.self() || r == nil {
		return nil, raft.ErrNotLeader
	}
	req := binary.AppendUvarint(nil, uint64(len(sg.q.VHost.Name)))
	req = append(req, sg.q.VHost.Name...)
	req = binary.AppendUvarint(req, uint64(len(sg.q.Name)))
	req = append(req, sg.q.Name...)
	req = binary.AppendUvarint(req, uint64(len(sg.q.Inc)))
	req = append(req, sg.q.Inc...)
	req = append(req, data...)
	ctx, cancel := context.WithTimeout(context.Background(), streamPublishTimeout)
	defer cancel()
	return r.p.Call(ctx, leader, mStreamPub, req)
}

// onStreamPub proposes an entry a member forwarded, on this node's group.
func (r *remote) onStreamPub(_ string, req []byte) ([]byte, error) {
	rd := &reader{b: req}
	vhost, name, inc := rd.string(), rd.string(), rd.string()
	if rd.bad {
		return nil, errors.New("bad stream publish")
	}
	v, ok := r.b.VHost(vhost)
	if !ok {
		return nil, errors.New("no such vhost")
	}
	q, ok := v.Queue(name)
	if !ok || q.stream == nil || q.stream.rep == nil || q.Inc != inc {
		return nil, errors.New("no such stream")
	}
	g := q.stream.rep.member()
	if g == nil {
		return nil, raft.ErrNotLeader
	}
	data := slices.Clone(rd.b)
	if len(data) >= 9 {
		// The leader's clock stamps the chunks.
		binary.BigEndian.PutUint64(data[1:9], uint64(time.Now().UnixMilli()))
	}
	ctx, cancel := context.WithTimeout(context.Background(), streamPublishTimeout)
	defer cancel()
	res, err := g.Propose(ctx, data)
	if err != nil {
		return nil, err
	}
	out, _ := res.Value.([]byte)
	return out, nil
}

// close stops this node's member; with remove its state is deleted too.
func (sg *streamGroup) close(remove bool) {
	sg.mu.Lock()
	if sg.closed {
		sg.mu.Unlock()
		return
	}
	sg.closed = true
	g := sg.group
	sg.group = nil
	sg.mu.Unlock()
	close(sg.stop)
	if g != nil {
		if h := sg.b.groupHost(); h != nil {
			h.StopGroup(sg.id, remove)
		}
	}
}
