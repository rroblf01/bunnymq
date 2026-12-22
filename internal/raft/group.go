package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// StateMachine is what a group replicates. Its methods run on the group's
// goroutine, one at a time.
type StateMachine interface {
	// Apply applies a committed entry (of any type) and returns the result
	// for its proposer.
	Apply(e Entry) any
	// Snapshot returns the state machine's image after the last applied
	// entry.
	Snapshot() ([]byte, error)
	// Restore replaces the state with a snapshot's.
	Restore(s *Snapshot) error
}

// SnapshotWriter is a state machine whose snapshots are too large to hold
// in memory: they are written to a file as a stream, sent to other members
// in chunks, and its Restore reads Snapshot.File. Its Snapshot method is not
// used.
type SnapshotWriter interface {
	WriteSnapshot(w io.Writer) error
}

// GroupConfig configures a running group member.
type GroupConfig struct {
	Group        string
	Member       string
	Storage      *Storage
	StateMachine StateMachine
	// Send hands messages to the transport; it must not block.
	Send func(group string, msgs []Message)
	// Tick is the clock unit (100 ms by default); elections time out
	// after ElectionTicks (10) to twice that, and leaders send heartbeats
	// every HeartbeatTicks (1).
	Tick           time.Duration
	ElectionTicks  int
	HeartbeatTicks int
	// SnapshotEvery is the number of applied entries between snapshots
	// (4096 by default). SnapshotAfter, when set, overrides it with a
	// number computed after each batch of applied entries, for a state
	// machine whose snapshots cost more as it grows.
	SnapshotEvery uint64
	SnapshotAfter func() uint64
	// MaxLogBytes bounds the data of applied entries kept in memory (8 MiB
	// by default); older entries are read back from the storage when a
	// member lagging behind needs them.
	MaxLogBytes int
	// OnStatus, when set, is called on the group's goroutine whenever the
	// member's role or the leader it knows changes. It must not block.
	OnStatus func(Status)
	// Bootstrap starts a new group with this membership when there is no
	// persisted state.
	Bootstrap *Membership
	Logger    *slog.Logger
}

// Result is a proposal's outcome: the index it was committed at and the
// state machine's answer.
type Result struct {
	Index uint64
	Value any
}

// Errors of a group.
var (
	// ErrDropped means a leader change discarded the proposal: it was not
	// applied.
	ErrDropped = errors.New("raft: proposal dropped by a leader change")
	// ErrUnknown means the member installed a snapshot past the proposal:
	// it may or may not have been applied.
	ErrUnknown = errors.New("raft: proposal outcome unknown")
	ErrStopped = errors.New("raft: group stopped")
)

// Group runs one member of a Raft group on its own goroutine.
type Group struct {
	cfg   GroupConfig
	r     *Raft
	inbox chan Message
	calls chan func()
	stopc chan struct{}
	done  chan struct{}
	once  sync.Once

	// Owned by the run goroutine.
	waiters        map[uint64]waiter
	appliedWaiters []appliedWaiter
	applied        uint64

	status atomic.Pointer[Status]
	err    atomic.Pointer[error]
}

type waiter struct {
	term uint64
	ch   chan groupResult
	// cb, when set, is called on the group's goroutine instead.
	cb func(Result, error)
}

func (w waiter) finish(r groupResult) {
	if w.cb != nil {
		w.cb(r.res, r.err)
		return
	}
	w.ch <- r
}

type groupResult struct {
	res Result
	err error
}

type appliedWaiter struct {
	index uint64
	ch    chan struct{}
}

// StartGroup restores a member from storage and starts it.
func StartGroup(cfg GroupConfig) (*Group, error) {
	if cfg.Tick <= 0 {
		cfg.Tick = 100 * time.Millisecond
	}
	if cfg.ElectionTicks <= 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 1
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 4096
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	hs, snap, ents, err := cfg.Storage.Load(cfg.Group)
	if err != nil {
		return nil, fmt.Errorf("raft group %s: %w", cfg.Group, err)
	}
	if snap != nil {
		if err := cfg.StateMachine.Restore(snap); err != nil {
			return nil, fmt.Errorf("raft group %s: restoring the snapshot: %w", cfg.Group, err)
		}
	}
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	r, err := New(Config{ID: cfg.Member, ElectionTicks: cfg.ElectionTicks, HeartbeatTicks: cfg.HeartbeatTicks,
		Rand: rng.Intn, HardState: hs, Snapshot: snap, Entries: ents, DataFrom: cfg.Storage.DataFrom(cfg.Group), Bootstrap: cfg.Bootstrap, MaxLogBytes: cfg.MaxLogBytes,
		LoadEntries: func(lo, hi uint64, maxBytes int) ([]Entry, error) {
			return cfg.Storage.Entries(cfg.Group, lo, hi, maxBytes)
		}})
	if err != nil {
		return nil, fmt.Errorf("raft group %s: %w", cfg.Group, err)
	}
	g := &Group{cfg: cfg, r: r, inbox: make(chan Message, 4096), calls: make(chan func(), 64),
		stopc: make(chan struct{}), done: make(chan struct{}), waiters: map[uint64]waiter{}}
	if snap != nil {
		g.applied = snap.Index
	}
	g.publishStatus()
	go g.run()
	return g, nil
}

// ID returns the group's id.
func (g *Group) ID() string { return g.cfg.Group }

// Step delivers a message from another member. A full inbox drops it, as a
// lossy network would; Raft recovers.
func (g *Group) Step(m Message) {
	select {
	case g.inbox <- m:
	default:
	}
}

// Status returns the member's last published state.
func (g *Group) Status() Status {
	s := *g.status.Load()
	s.Membership = s.Membership.clone()
	if s.Match != nil {
		m := make(map[string]uint64, len(s.Match))
		for k, v := range s.Match {
			m[k] = v
		}
		s.Match = m
	}
	return s
}

// Leader returns the current leader's id, or "".
func (g *Group) Leader() string { return g.Status().Leader }

// Err returns the error that stopped the group, if any.
func (g *Group) Err() error {
	if e := g.err.Load(); e != nil {
		return *e
	}
	return nil
}

// Done is closed when the group stops.
func (g *Group) Done() <-chan struct{} { return g.done }

// Stop stops the member; pending proposals fail with ErrStopped.
func (g *Group) Stop() {
	g.once.Do(func() { close(g.stopc) })
	<-g.done
}

// call runs fn on the group's goroutine.
func (g *Group) call(ctx context.Context, fn func()) error {
	select {
	case g.calls <- fn:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return ErrStopped
	}
}

func (g *Group) wait(ctx context.Context, ch chan groupResult) (Result, error) {
	select {
	case r := <-ch:
		return r.res, r.err
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case <-g.done:
		return Result{}, ErrStopped
	}
}

// Propose replicates a command and returns the state machine's result once
// it is applied on this member. It fails with ErrNotLeader on a follower.
func (g *Group) Propose(ctx context.Context, data []byte) (Result, error) {
	return g.propose(ctx, func() (uint64, uint64, error) { return g.r.Propose(data) })
}

// ProposeMembership changes the membership by one member.
func (g *Group) ProposeMembership(ctx context.Context, m Membership) (Result, error) {
	return g.propose(ctx, func() (uint64, uint64, error) { return g.r.ProposeMembership(m) })
}

func (g *Group) propose(ctx context.Context, fn func() (uint64, uint64, error)) (Result, error) {
	ch := make(chan groupResult, 1)
	if err := g.call(ctx, func() {
		idx, term, err := fn()
		if err != nil {
			ch <- groupResult{err: err}
			return
		}
		if old, ok := g.waiters[idx]; ok {
			old.finish(groupResult{err: ErrDropped})
		}
		g.waiters[idx] = waiter{term: term, ch: ch}
	}); err != nil {
		return Result{}, err
	}
	return g.wait(ctx, ch)
}

// ProposeAsync replicates a command without waiting: done is called on the
// group's goroutine once the command is applied on this member, or with the
// error that stopped it. Commands proposed one after the other from one
// goroutine are applied in that order. done must not block.
func (g *Group) ProposeAsync(data []byte, done func(Result, error)) {
	fn := func() {
		idx, term, err := g.r.Propose(data)
		if err != nil {
			done(Result{}, err)
			return
		}
		if old, ok := g.waiters[idx]; ok {
			old.finish(groupResult{err: ErrDropped})
		}
		g.waiters[idx] = waiter{term: term, cb: done}
	}
	select {
	case g.calls <- fn:
	case <-g.done:
		done(Result{}, ErrStopped)
	}
}

// TransferLeadership asks the leader to hand over to another voter.
func (g *Group) TransferLeadership(ctx context.Context, to string) error {
	ch := make(chan error, 1)
	if err := g.call(ctx, func() { ch <- g.r.TransferLeadership(to) }); err != nil {
		return err
	}
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Campaign makes the member start an election now.
func (g *Group) Campaign(ctx context.Context) error {
	return g.call(ctx, func() { g.r.Campaign() })
}

// WaitApplied returns once the member applied index, for reading its own
// writes after a proposal forwarded to the leader.
func (g *Group) WaitApplied(ctx context.Context, index uint64) error {
	ch := make(chan struct{})
	if err := g.call(ctx, func() {
		if g.applied >= index {
			close(ch)
			return
		}
		g.appliedWaiters = append(g.appliedWaiters, appliedWaiter{index, ch})
	}); err != nil {
		return err
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return ErrStopped
	}
}

func (g *Group) run() {
	defer close(g.done)
	t := time.NewTicker(g.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			g.r.Tick()
		case m := <-g.inbox:
			g.r.Step(m)
			for i := 0; i < 255; i++ {
				select {
				case m := <-g.inbox:
					g.r.Step(m)
					continue
				default:
				}
				break
			}
		case fn := <-g.calls:
			fn()
		case <-g.stopc:
			g.failAll(ErrStopped)
			return
		}
		if err := g.process(); err != nil {
			g.cfg.Logger.Error("Raft group stopped", "group", g.cfg.Group, "error", err)
			g.err.Store(&err)
			g.failAll(err)
			return
		}
	}
}

func (g *Group) failAll(err error) {
	for idx, w := range g.waiters {
		w.finish(groupResult{err: err})
		delete(g.waiters, idx)
	}
}

// process does the Ready work: persist, send, apply, snapshot.
func (g *Group) process() error {
	for g.r.HasReady() {
		rd := g.r.Ready()
		// A leader's appends go out while it writes its own copy, as in
		// etcd and Ra: an entry is committed once a majority has written
		// it, whether or not the leader is among them. Everything else
		// (votes, acknowledgements) waits for the write.
		msgs := rd.Messages
		if g.cfg.Send != nil && len(msgs) > 0 {
			var early, late []Message
			for _, m := range msgs {
				if m.Type == MsgApp {
					early = append(early, m)
				} else {
					late = append(late, m)
				}
			}
			if len(early) > 0 {
				g.cfg.Send(g.cfg.Group, early)
			}
			msgs = late
		}
		if rd.HardState != nil || rd.Snapshot != nil || len(rd.Entries) > 0 {
			if err := g.cfg.Storage.Save(g.cfg.Group, rd.HardState, rd.Snapshot, rd.Entries); err != nil {
				return err
			}
		}
		if s := rd.Snapshot; s != nil {
			if err := g.cfg.StateMachine.Restore(s); err != nil {
				return fmt.Errorf("restoring a snapshot: %w", err)
			}
			for idx, w := range g.waiters {
				if idx <= s.Index {
					w.finish(groupResult{err: ErrUnknown})
					delete(g.waiters, idx)
				}
			}
			g.applied = s.Index
		}
		if len(msgs) > 0 && g.cfg.Send != nil {
			g.cfg.Send(g.cfg.Group, msgs)
		}
		for _, e := range rd.Committed {
			v := g.cfg.StateMachine.Apply(e)
			if w, ok := g.waiters[e.Index]; ok {
				delete(g.waiters, e.Index)
				if w.term == e.Term {
					w.finish(groupResult{res: Result{Index: e.Index, Value: v}})
				} else {
					w.finish(groupResult{err: ErrDropped})
				}
			}
			g.applied = e.Index
		}
		g.r.Advance(rd)
		if len(g.appliedWaiters) > 0 {
			keep := g.appliedWaiters[:0]
			for _, w := range g.appliedWaiters {
				if g.applied >= w.index {
					close(w.ch)
				} else {
					keep = append(keep, w)
				}
			}
			g.appliedWaiters = keep
		}
		every := g.cfg.SnapshotEvery
		if g.cfg.SnapshotAfter != nil {
			every = max(g.cfg.SnapshotAfter(), 1)
		}
		if g.applied >= g.r.log.snapIndex()+every {
			if err := g.snapshot(); err != nil {
				return err
			}
		}
	}
	g.publishStatus()
	return nil
}

// TakeSnapshot compacts the log into a snapshot of the state machine now,
// rather than after SnapshotEvery entries. A new member then receives the
// state as a snapshot rather than as the log.
func (g *Group) TakeSnapshot(ctx context.Context) error {
	errc := make(chan error, 1)
	err := g.call(ctx, func() {
		if g.applied <= g.r.log.snapIndex() {
			errc <- nil
			return
		}
		errc <- g.snapshot()
	})
	if err != nil {
		return err
	}
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-g.done:
		return ErrStopped
	}
}

func (g *Group) snapshot() error {
	if w, ok := g.cfg.StateMachine.(SnapshotWriter); ok {
		path, err := g.cfg.Storage.WriteSnapshotFile(g.cfg.Group, g.applied, w.WriteSnapshot)
		if err != nil {
			return fmt.Errorf("taking a snapshot: %w", err)
		}
		if err := g.r.CompactFile(g.applied, path); err != nil {
			return err
		}
		return g.cfg.Storage.Compact(g.cfg.Group, g.r.LastSnapshot())
	}
	data, err := g.cfg.StateMachine.Snapshot()
	if err != nil {
		return fmt.Errorf("taking a snapshot: %w", err)
	}
	if err := g.r.Compact(g.applied, data); err != nil {
		return err
	}
	return g.cfg.Storage.Compact(g.cfg.Group, g.r.LastSnapshot())
}

func (g *Group) publishStatus() {
	s := g.r.Status()
	s.Applied = g.applied
	s.Snapshot = g.r.log.snapIndex()
	old := g.status.Swap(&s)
	if g.cfg.OnStatus != nil && (old == nil || old.Role != s.Role || old.Leader != s.Leader || old.Term != s.Term) {
		g.cfg.OnStatus(s)
	}
}
