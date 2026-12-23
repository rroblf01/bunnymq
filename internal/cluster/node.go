package cluster

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/raft"
)

// MetaGroup is the id of the metadata Raft group.
const MetaGroup = "meta"

// ErrTimeout is returned when a metadata change does not commit in time,
// as with RabbitMQ's 30 second metadata store timeout.
var ErrTimeout = errors.New("cluster: the metadata store operation timed out")

// NodeConfig configures a cluster node.
type NodeConfig struct {
	Transport *Transport
	Storage   *raft.Storage
	// Metadata is the metadata state machine; its Apply returns the
	// encoded result of a command ([]byte).
	Metadata raft.StateMachine
	// Discover returns the nodes to form a cluster with (this one may be
	// among them).
	Discover func() []string
	// Tick and ElectionTicks tune the metadata group (100 ms and 10 by
	// default); Timeout bounds metadata changes (30 s).
	Tick          time.Duration
	ElectionTicks int
	Timeout       time.Duration
	// FormationWait is how long a node waits for the seed node before
	// forming a cluster with the nodes it can reach (10 s).
	FormationWait time.Duration
	// JoinOnly makes a node with no state wait to join a cluster, never
	// forming one (rabbitmqctl join_cluster).
	JoinOnly bool
	Logger   *slog.Logger
}

// Node is this broker's membership in a cluster.
type Node struct {
	cfg  NodeConfig
	tr   *Transport
	self string

	mu   sync.Mutex
	meta *raft.Group
	// groups are the other groups this node is a member of: one per
	// quorum queue.
	groups map[string]*raft.Group
	// streams are the snapshot images being sent, by group and member.
	streams map[string]uint64
	// openers are the groups' sources of snapshot images (see GroupSpec).
	openers map[string]func(path string) (SnapshotFile, error)

	stop   chan struct{}
	formed chan struct{}
	once   sync.Once
}

// Info is what a node says about its membership.
type Info struct {
	Node    string   `json:"node"`
	Member  bool     `json:"member"`
	Leader  string   `json:"leader,omitempty"`
	Voters  []string `json:"voters,omitempty"`
	Learner []string `json:"learners,omitempty"`
}

// NewNode creates a node; Start joins or forms the cluster.
func NewNode(cfg NodeConfig) *Node {
	if cfg.Tick <= 0 {
		cfg.Tick = 100 * time.Millisecond
	}
	if cfg.ElectionTicks <= 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.FormationWait <= 0 {
		cfg.FormationWait = 10 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	n := &Node{cfg: cfg, tr: cfg.Transport, self: cfg.Transport.Node(), stop: make(chan struct{}), formed: make(chan struct{})}
	n.tr.HandleRaft(func(from, group string, m raft.Message) {
		if g := n.group(group); g != nil {
			g.Step(m)
		}
	})
	n.tr.HandleCall(mSnapChunk, n.onSnapChunk)
	n.tr.HandleCall("cluster.info", func(string, []byte) ([]byte, error) { return json.Marshal(n.Info()) })
	n.tr.HandleCall("cluster.join", func(_ string, req []byte) ([]byte, error) {
		return nil, n.addMember(context.Background(), string(req))
	})
	n.tr.HandleCall("cluster.forget", func(_ string, req []byte) ([]byte, error) {
		return nil, n.removeMember(context.Background(), string(req))
	})
	n.tr.HandleCall("cluster.propose", func(_ string, req []byte) ([]byte, error) {
		g := n.group(MetaGroup)
		if g == nil {
			return nil, raft.ErrNotLeader
		}
		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.Timeout)
		defer cancel()
		r, err := g.Propose(ctx, req)
		if err != nil {
			return nil, err
		}
		v, _ := r.Value.([]byte)
		return json.Marshal(proposeReply{Index: r.Index, Value: v})
	})
	return n
}

type proposeReply struct {
	Index uint64 `json:"index"`
	Value []byte `json:"value"`
}

// Self returns this node's name.
func (n *Node) Self() string { return n.self }

func (n *Node) group(id string) *raft.Group {
	n.mu.Lock()
	defer n.mu.Unlock()
	if id == MetaGroup {
		return n.meta
	}
	return n.groups[id]
}

// GroupSpec describes a group other than the metadata one, such as a quorum
// queue's.
type GroupSpec struct {
	ID           string
	StateMachine raft.StateMachine
	// Members bootstrap the group when this member has no state for it:
	// every member starts from the same membership.
	Members       []string
	SnapshotAfter func() uint64
	OnStatus      func(raft.Status)
	// OpenSnapshot, when set, opens the image to send for a snapshot whose
	// file is at path: a group whose snapshot is a small description of
	// files it keeps elsewhere sends those instead (a replicated stream).
	OpenSnapshot func(path string) (SnapshotFile, error)
}

// SnapshotFile is a snapshot image to send: the bytes at any offset.
type SnapshotFile interface {
	io.ReaderAt
	io.Closer
	Size() int64
}

type osSnapshotFile struct{ *os.File }

func (f osSnapshotFile) Size() int64 {
	st, err := f.Stat()
	if err != nil {
		return 0
	}
	return st.Size()
}

// StartGroup starts this node's member of a group, from its stored state or
// from the spec's members.
func (n *Node) StartGroup(spec GroupSpec) (*raft.Group, error) {
	n.mu.Lock()
	if g := n.groups[spec.ID]; g != nil {
		n.mu.Unlock()
		return g, nil
	}
	n.mu.Unlock()
	var boot *raft.Membership
	if len(spec.Members) > 0 {
		boot = &raft.Membership{Voters: spec.Members}
	}
	if spec.OpenSnapshot != nil {
		n.mu.Lock()
		if n.openers == nil {
			n.openers = map[string]func(string) (SnapshotFile, error){}
		}
		n.openers[spec.ID] = spec.OpenSnapshot
		n.mu.Unlock()
	}
	g, err := raft.StartGroup(raft.GroupConfig{Group: spec.ID, Member: n.self, Storage: n.cfg.Storage,
		StateMachine: spec.StateMachine, Send: n.sendRaft, Tick: n.cfg.Tick, ElectionTicks: n.cfg.ElectionTicks,
		SnapshotAfter: spec.SnapshotAfter, OnStatus: spec.OnStatus, Bootstrap: boot, Logger: n.cfg.Logger})
	if err != nil {
		return nil, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if other := n.groups[spec.ID]; other != nil {
		g.Stop()
		return other, nil
	}
	if n.groups == nil {
		n.groups = map[string]*raft.Group{}
	}
	n.groups[spec.ID] = g
	return g, nil
}

// StopGroup stops this node's member of a group; with remove its stored
// state is deleted too, as when the queue is.
func (n *Node) StopGroup(id string, remove bool) {
	n.mu.Lock()
	g := n.groups[id]
	delete(n.groups, id)
	delete(n.openers, id)
	n.mu.Unlock()
	if g != nil {
		g.Stop()
		<-g.Done()
	}
	if remove {
		_ = n.cfg.Storage.Delete(id)
	}
}

func (n *Node) startMeta(bootstrap *raft.Membership) error {
	g, err := raft.StartGroup(raft.GroupConfig{Group: MetaGroup, Member: n.self, Storage: n.cfg.Storage,
		StateMachine: n.cfg.Metadata, Send: n.sendRaft, Tick: n.cfg.Tick, ElectionTicks: n.cfg.ElectionTicks,
		SnapshotEvery: 1024, Bootstrap: bootstrap, Logger: n.cfg.Logger})
	if err != nil {
		return err
	}
	n.mu.Lock()
	n.meta = g
	n.mu.Unlock()
	return nil
}

// Start restarts the metadata group from storage, or joins or forms the
// cluster. It returns once this node is a member.
func (n *Node) Start(ctx context.Context) error {
	if slices.Contains(n.cfg.Storage.Groups(), MetaGroup) {
		if err := n.startMeta(nil); err != nil {
			return err
		}
		n.markFormed()
		return nil
	}
	// A node with no state waits, as a non-voting member, for the leader.
	if err := n.startMeta(nil); err != nil {
		return err
	}
	deadline := time.Now().Add(n.cfg.FormationWait)
	for attempt := 0; ; attempt++ {
		peers := n.peers()
		if len(peers) == 0 && !n.cfg.JoinOnly {
			return n.bootstrap()
		}
		reachable := []string{n.self}
		for _, p := range peers {
			info, err := n.remoteInfo(ctx, p)
			if err != nil {
				continue
			}
			reachable = append(reachable, p)
			if info.Member {
				if err := n.joinVia(ctx, p); err != nil {
					n.cfg.Logger.Warn("Could not join the cluster", "node", p, "error", err)
					continue
				}
				n.cfg.Logger.Info("Joined the cluster", "via", p)
				n.markFormed()
				return nil
			}
		}
		// Nobody has formed a cluster: the first node forms it, or, once
		// the wait is over, the first of those reachable.
		all := append(append([]string(nil), peers...), n.self)
		slices.Sort(all)
		slices.Sort(reachable)
		if !n.cfg.JoinOnly && (all[0] == n.self || (time.Now().After(deadline) && reachable[0] == n.self)) {
			return n.bootstrap()
		}
		if attempt%10 == 0 {
			n.cfg.Logger.Info("Waiting for the cluster to form", "seed", all[0])
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stop:
			return ErrClosed
		case <-time.After(500 * time.Millisecond):
		}
		if n.Info().Member {
			// Another node added this one while it waited.
			n.markFormed()
			return nil
		}
	}
}

func (n *Node) bootstrap() error {
	// Restart the waiting group with a membership of its own.
	n.mu.Lock()
	g := n.meta
	n.meta = nil
	n.mu.Unlock()
	if g != nil {
		g.Stop()
	}
	if err := n.startMeta(&raft.Membership{Voters: []string{n.self}}); err != nil {
		return err
	}
	// The cluster starts from this node's state: a snapshot of it is what
	// the nodes that join receive.
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.Timeout)
	defer cancel()
	n.mu.Lock()
	g = n.meta
	n.mu.Unlock()
	if err := g.WaitApplied(ctx, 1); err != nil {
		return err
	}
	if err := g.TakeSnapshot(ctx); err != nil {
		return err
	}
	n.cfg.Logger.Info("Formed a new cluster", "node", n.self)
	n.markFormed()
	return nil
}

func (n *Node) markFormed() { n.once.Do(func() { close(n.formed) }) }

// Formed is closed once the node is a member.
func (n *Node) Formed() <-chan struct{} { return n.formed }

func (n *Node) peers() []string {
	var out []string
	if n.cfg.Discover != nil {
		for _, p := range n.cfg.Discover() {
			if p != n.self && !slices.Contains(out, p) {
				out = append(out, p)
			}
		}
	}
	slices.Sort(out)
	return out
}

func (n *Node) remoteInfo(ctx context.Context, node string) (Info, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	b, err := n.tr.Call(ctx, node, "cluster.info", nil)
	if err != nil {
		return Info{}, err
	}
	var info Info
	err = json.Unmarshal(b, &info)
	return info, err
}

func (n *Node) joinVia(ctx context.Context, node string) error {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.Timeout)
	defer cancel()
	for {
		info, err := n.remoteInfo(ctx, node)
		if err != nil {
			return err
		}
		target := info.Leader
		if target == "" {
			target = node
		}
		_, err = n.tr.Call(ctx, target, "cluster.join", []byte(n.self))
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// Info reports this node's view of the membership.
func (n *Node) Info() Info {
	g := n.group(MetaGroup)
	if g == nil {
		return Info{Node: n.self}
	}
	s := g.Status()
	return Info{Node: n.self, Member: s.Membership.IsMember(n.self), Leader: s.Leader,
		Voters: s.Membership.Voters, Learner: s.Membership.Learners}
}

// Members lists every member of the cluster, sorted.
func (n *Node) Members() []string {
	info := n.Info()
	out := append(append([]string(nil), info.Voters...), info.Learner...)
	slices.Sort(out)
	return out
}

// Running lists the members this node is connected to, and itself.
func (n *Node) Running() []string {
	var out []string
	for _, m := range n.Members() {
		if m == n.self || n.tr.Connected(m) {
			out = append(out, m)
		}
	}
	return out
}

// Leader returns the metadata leader, or "".
func (n *Node) Leader() string { return n.Info().Leader }

// Transport returns the node's transport.
func (n *Node) Transport() *Transport { return n.tr }

// addMember adds a node as a learner, waits for it to catch up and makes it
// a voter. It runs on the leader.
func (n *Node) addMember(ctx context.Context, node string) error {
	g := n.group(MetaGroup)
	if g == nil {
		return raft.ErrNotLeader
	}
	ctx, cancel := context.WithTimeout(ctx, n.cfg.Timeout)
	defer cancel()
	change := func(f func(m raft.Membership) (raft.Membership, bool)) error {
		for {
			m, ok := f(g.Status().Membership)
			if !ok {
				return nil
			}
			_, err := g.ProposeMembership(ctx, m)
			if err == nil {
				return nil
			}
			if !errors.Is(err, raft.ErrConfigPending) || ctx.Err() != nil {
				return err
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if err := change(func(m raft.Membership) (raft.Membership, bool) {
		if m.IsMember(node) {
			return m, false
		}
		m.Learners = append(m.Learners, node)
		return m, true
	}); err != nil {
		return err
	}
	n.tr.Connect(node)
	for {
		s := g.Status()
		if s.Role != raft.Leader {
			return raft.ErrNotLeader
		}
		if s.Match[node] >= s.Commit {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return change(func(m raft.Membership) (raft.Membership, bool) {
		if m.IsVoter(node) {
			return m, false
		}
		m.Learners = slices.DeleteFunc(m.Learners, func(s string) bool { return s == node })
		m.Voters = append(m.Voters, node)
		return m, true
	})
}

func (n *Node) removeMember(ctx context.Context, node string) error {
	g := n.group(MetaGroup)
	if g == nil {
		return raft.ErrNotLeader
	}
	ctx, cancel := context.WithTimeout(ctx, n.cfg.Timeout)
	defer cancel()
	for {
		m := g.Status().Membership
		if !m.IsMember(node) {
			return nil
		}
		m.Voters = slices.DeleteFunc(m.Voters, func(s string) bool { return s == node })
		m.Learners = slices.DeleteFunc(m.Learners, func(s string) bool { return s == node })
		_, err := g.ProposeMembership(ctx, m)
		if err == nil {
			n.tr.Disconnect(node)
			return nil
		}
		if !errors.Is(err, raft.ErrConfigPending) || ctx.Err() != nil {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Forget removes a node from the cluster, as rabbitmqctl
// forget_cluster_node does; the leader makes the change.
func (n *Node) Forget(ctx context.Context, node string) error {
	if node == n.self {
		return fmt.Errorf("cluster: a node cannot forget itself")
	}
	if !slices.Contains(n.Members(), node) {
		return fmt.Errorf("cluster: %s is not a member", node)
	}
	return n.onLeader(ctx, "cluster.forget", []byte(node), nil)
}

// Propose replicates a metadata command and returns its result once this
// node has applied it, so the caller sees its own write.
func (n *Node) Propose(ctx context.Context, cmd []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.Timeout)
	defer cancel()
	var reply proposeReply
	if err := n.onLeader(ctx, "cluster.propose", cmd, &reply); err != nil {
		if ctx.Err() != nil {
			return nil, ErrTimeout
		}
		return nil, err
	}
	if g := n.group(MetaGroup); g != nil {
		if err := g.WaitApplied(ctx, reply.Index); err != nil {
			return nil, ErrTimeout
		}
	}
	return reply.Value, nil
}

// onLeader makes a call on the metadata leader, following leader changes
// until the context ends.
func (n *Node) onLeader(ctx context.Context, method string, req []byte, out any) error {
	for {
		leader := n.Leader()
		if leader != "" {
			b, err := n.tr.Call(ctx, leader, method, req)
			if err == nil {
				if out != nil {
					return json.Unmarshal(b, out)
				}
				return nil
			}
			var re *RemoteError
			if errors.As(err, &re) && re.Msg != raft.ErrNotLeader.Error() && re.Msg != raft.ErrDropped.Error() &&
				re.Msg != raft.ErrTransferring.Error() {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// WaitLeader waits until the metadata group has a leader.
func (n *Node) WaitLeader(ctx context.Context) error {
	for n.Leader() == "" {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil
}

// Stop stops the node's groups (the transport is closed by its owner).
func (n *Node) Stop() {
	select {
	case <-n.stop:
	default:
		close(n.stop)
	}
	n.mu.Lock()
	g := n.meta
	n.meta = nil
	groups := n.groups
	n.groups = nil
	n.mu.Unlock()
	if g != nil {
		g.Stop()
	}
	for _, g := range groups {
		g.Stop()
	}
}

// snapResendAfter is how long a completed transfer of an image keeps the
// leader from sending it again while the member installs it.
var snapResendAfter = 2 * time.Minute

// Snapshot images too large for one message are sent in chunks of
// snapChunk bytes, by calls, ahead of the MsgSnap that announces them.
const (
	mSnapChunk = "raft.snapchunk"
	snapChunk  = 1 << 20
	// A chunk's flags: it is the last of its image; it carries the id and
	// the total size of its transfer.
	snapLast     = 1
	snapExtended = 2
)

// sendRaft sends a group's messages; a snapshot whose image is a file goes
// in chunks.
func (n *Node) sendRaft(group string, msgs []raft.Message) {
	var kept []raft.Message
	for _, m := range msgs {
		if m.Type == raft.MsgSnap && m.Snapshot != nil && m.Snapshot.File != "" {
			n.streamSnapshot(group, m)
			continue
		}
		kept = append(kept, m)
	}
	if len(kept) > 0 {
		n.tr.SendRaft(group, kept)
	}
}

// streamSnapshot sends a snapshot image to a member, unless it is already
// on its way: the leader asks again while a long transfer runs.
func (n *Node) streamSnapshot(group string, m raft.Message) {
	key := group + "\x00" + m.To
	index := m.Snapshot.Index
	n.mu.Lock()
	if n.streams == nil {
		n.streams = map[string]uint64{}
	}
	if n.streams[key] == index {
		n.mu.Unlock()
		return
	}
	n.streams[key] = index
	n.mu.Unlock()
	go func() {
		current := func() bool {
			n.mu.Lock()
			defer n.mu.Unlock()
			return n.streams[key] == index
		}
		err := n.sendSnapshotFile(group, m, current)
		forget := func() {
			n.mu.Lock()
			if n.streams[key] == index {
				delete(n.streams, key)
			}
			n.mu.Unlock()
		}
		if err == nil {
			// The member installs the image for a while (a large stream's
			// is hundreds of megabytes) before it answers: do not send it
			// again meanwhile.
			time.AfterFunc(snapResendAfter, forget)
		} else {
			forget()
		}
		if err != nil {
			n.cfg.Logger.Debug("snapshot transfer failed", "group", group, "to", m.To, "index", index, "error", err)
		}
	}()
}

func (n *Node) sendSnapshotFile(group string, m raft.Message, current func() bool) error {
	n.mu.Lock()
	open := n.openers[group]
	n.mu.Unlock()
	var f SnapshotFile
	if open != nil {
		var err error
		if f, err = open(m.Snapshot.File); err != nil {
			return err
		}
	} else {
		file, err := os.Open(m.Snapshot.File)
		if err != nil {
			return err
		}
		f = osSnapshotFile{file}
	}
	defer f.Close()
	size := f.Size()
	head := m
	snap := *m.Snapshot
	snap.File, snap.Data = "", nil
	head.Snapshot = &snap
	hdr := raft.AppendMessage(nil, head)
	buf := make([]byte, snapChunk)
	// Every transfer has its own id: the receiver keeps its chunks in a file
	// of their own, so that a second transfer of the same image (another
	// leader's, or this one's again) cannot overwrite what the first left
	// for the group to adopt.
	var xfer [8]byte
	_, _ = rand.Read(xfer[:])
	var off uint64
	for {
		k, rerr := f.ReadAt(buf[:min(int64(len(buf)), size-int64(off))], int64(off))
		if rerr != nil && rerr != io.EOF {
			return rerr
		}
		last := int64(off)+int64(k) >= size
		req := binary.AppendUvarint(nil, uint64(len(group)))
		req = append(req, group...)
		req = binary.AppendUvarint(req, uint64(len(hdr)))
		req = append(req, hdr...)
		req = binary.AppendUvarint(req, off)
		flags := byte(snapExtended)
		if last {
			flags |= snapLast
		}
		req = append(req, flags)
		req = append(req, xfer[:]...)
		req = binary.BigEndian.AppendUint64(req, uint64(size))
		req = append(req, buf[:k]...)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := n.tr.Call(ctx, m.To, mSnapChunk, req)
		cancel()
		if err != nil {
			return err
		}
		if last {
			return nil
		}
		off += uint64(k)
		if !current() {
			return errors.New("superseded by a newer snapshot")
		}
	}
}

// onSnapChunk writes a chunk of a snapshot image; with the last one, the
// MsgSnap goes to the group with the received file.
func (n *Node) onSnapChunk(_ string, req []byte) ([]byte, error) {
	d := decoder{b: req}
	group := d.str()
	hdr := []byte(d.str())
	off := d.uvarint()
	flags := d.byte()
	var xfer, total uint64
	if flags&snapExtended != 0 {
		if len(d.b) < 16 {
			return nil, errors.New("short snapshot chunk")
		}
		xfer, total = binary.BigEndian.Uint64(d.b), binary.BigEndian.Uint64(d.b[8:])
		d.b = d.b[16:]
	}
	if d.err != nil {
		return nil, d.err
	}
	g := n.group(group)
	if g == nil {
		return nil, fmt.Errorf("not a member of group %q", group)
	}
	m, err := raft.DecodeMessage(hdr)
	if err != nil || m.Snapshot == nil {
		return nil, fmt.Errorf("bad snapshot header: %v", err)
	}
	path, err := n.receiveSnapChunk(group, m.Snapshot.Index, xfer, total, flags&snapExtended != 0, off, d.b, flags&snapLast != 0)
	if err != nil {
		return nil, err
	}
	if path != "" {
		m.Snapshot.File = path
		g.Step(m)
	}
	return nil, nil
}

// receiveSnapChunk writes a chunk at off of the image of transfer xfer; it
// returns the image's path once its last chunk is in and the image is as long
// as its sender said (total), "" until then. A transfer that does not follow
// what it sent, or ends short, leaves no file behind to be adopted.
func (n *Node) receiveSnapChunk(group string, index, xfer, total uint64, extended bool, off uint64, data []byte, last bool) (string, error) {
	path := n.cfg.Storage.IncomingSnapshotPath(group, index)
	if extended {
		path += fmt.Sprintf(".%016x", xfer)
	}
	flag := os.O_WRONLY
	if off == 0 {
		flag |= os.O_CREATE | os.O_TRUNC
	}
	f, err := os.OpenFile(path, flag, 0o600)
	if err != nil {
		return "", err
	}
	if st, err := f.Stat(); err != nil || uint64(st.Size()) != off {
		f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("snapshot chunk at %d does not follow what was received", off)
	}
	_, err = f.WriteAt(data, int64(off))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(path)
		return "", err
	}
	if !last {
		return "", nil
	}
	if extended && off+uint64(len(data)) != total {
		_ = os.Remove(path)
		return "", fmt.Errorf("snapshot image is %d bytes, its sender said %d", off+uint64(len(data)), total)
	}
	return path, nil
}
