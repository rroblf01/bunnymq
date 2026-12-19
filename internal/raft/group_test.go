package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// listSM is a state machine holding the commands applied.
type listSM struct {
	mu   sync.Mutex
	cmds []string
}

func (s *listSM) Apply(e Entry) any {
	if e.Type != EntryNormal {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmds = append(s.cmds, string(e.Data))
	return len(s.cmds)
}

func (s *listSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.Marshal(s.cmds)
}

func (s *listSM) Restore(sn *Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmds = nil
	return json.Unmarshal(sn.Data, &s.cmds)
}

func (s *listSM) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.cmds)
}

// fileSM is a listSM whose snapshots are files.
type fileSM struct{ *listSM }

func (s *fileSM) WriteSnapshot(w io.Writer) error {
	data, err := s.listSM.Snapshot()
	if err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

func (s *fileSM) Restore(sn *Snapshot) error {
	if sn.File == "" {
		return errors.New("a snapshot without its file")
	}
	data, err := os.ReadFile(sn.File)
	if err != nil {
		return err
	}
	return s.listSM.Restore(&Snapshot{Data: data})
}

// cluster runs groups in one process, with a switchable network.
type cluster struct {
	t      *testing.T
	mu     sync.Mutex
	groups map[string]*Group
	sms    map[string]*listSM
	dirs   map[string]string
	stores map[string]*Storage
	cut    map[string]bool
	// snapEvery, maxLogBytes and fileSnaps configure the members started
	// next.
	snapEvery   uint64
	maxLogBytes int
	fileSnaps   bool
}

func newCluster(t *testing.T, ids ...string) *cluster {
	c := &cluster{t: t, groups: map[string]*Group{}, sms: map[string]*listSM{}, dirs: map[string]string{},
		stores: map[string]*Storage{}, cut: map[string]bool{}, snapEvery: 20}
	for _, id := range ids {
		c.dirs[id] = t.TempDir()
		c.start(id, &Membership{Voters: ids})
	}
	t.Cleanup(func() {
		for _, id := range ids {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) send(group string, msgs []Message) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range msgs {
		if g := c.groups[m.To]; g != nil && !c.cut[m.From] && !c.cut[m.To] {
			g.Step(m)
		}
	}
}

func (c *cluster) start(id string, bootstrap *Membership) {
	if c.dirs[id] == "" {
		c.dirs[id] = c.t.TempDir()
	}
	st, err := OpenStorage(c.dirs[id], false)
	if err != nil {
		c.t.Fatal(err)
	}
	sm := &listSM{}
	var machine StateMachine = sm
	if c.fileSnaps {
		machine = &fileSM{sm}
	}
	g, err := StartGroup(GroupConfig{Group: "meta", Member: id, Storage: st, StateMachine: machine, Send: c.send,
		Tick: 5 * time.Millisecond, SnapshotEvery: c.snapEvery, MaxLogBytes: c.maxLogBytes, Bootstrap: bootstrap})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.groups[id], c.sms[id], c.stores[id] = g, sm, st
	c.mu.Unlock()
}

func (c *cluster) stop(id string) {
	c.mu.Lock()
	g, st := c.groups[id], c.stores[id]
	delete(c.groups, id)
	c.mu.Unlock()
	if g != nil {
		g.Stop()
		_ = st.Close()
	}
}

func (c *cluster) leader() *Group {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, g := range c.groups {
		if s := g.Status(); s.Role == Leader && !c.cut[s.ID] {
			return g
		}
	}
	return nil
}

// propose retries a command on the leader until it is applied.
func (c *cluster) propose(cmd string) Result {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.leader(); l != nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			r, err := l.Propose(ctx, []byte(cmd))
			cancel()
			if err == nil {
				return r
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("%s was never applied", cmd)
	return Result{}
}

func (c *cluster) waitSame(n int) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		ok := true
		var ref []string
		for id := range c.groups {
			l := c.sms[id].list()
			if len(l) != n || (ref != nil && !slices.Equal(l, ref)) {
				ok = false
			}
			ref = l
		}
		c.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	for id, sm := range c.sms {
		c.t.Logf("%s: %d commands", id, len(sm.list()))
	}
	c.t.Fatalf("members did not converge on %d commands", n)
}

func TestGroupReplicatesAndRecovers(t *testing.T) {
	c := newCluster(t, "a", "b", "c")
	for i := 0; i < 30; i++ {
		r := c.propose(fmt.Sprintf("c%d", i))
		if r.Value != i+1 {
			t.Fatalf("result %v for command %d", r.Value, i)
		}
	}
	c.waitSame(30)

	// A follower stops, the others go on and snapshot; it comes back from
	// its storage and catches up from a snapshot.
	l := c.leader()
	var f string
	for _, id := range []string{"a", "b", "c"} {
		if id != l.Status().ID {
			f = id
			break
		}
	}
	c.stop(f)
	for i := 30; i < 80; i++ {
		c.propose(fmt.Sprintf("c%d", i))
	}
	c.start(f, nil)
	c.waitSame(80)

	// The whole group restarts from storage.
	for _, id := range []string{"a", "b", "c"} {
		c.stop(id)
	}
	for _, id := range []string{"a", "b", "c"} {
		c.start(id, nil)
	}
	c.waitSame(80)
	c.propose("after restart")
	c.waitSame(81)
}

func TestGroupFollowerRefusesProposals(t *testing.T) {
	c := newCluster(t, "a", "b", "c")
	c.propose("x")
	l := c.leader().Status().ID
	for id, g := range c.groups {
		if id != l {
			if _, err := g.Propose(context.Background(), []byte("y")); !errors.Is(err, ErrNotLeader) {
				t.Fatalf("follower answered %v", err)
			}
			if g.Leader() != l {
				t.Fatalf("follower thinks %q leads, not %q", g.Leader(), l)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := g.WaitApplied(ctx, c.leader().Status().Commit); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
}

func TestGroupLeaderLoss(t *testing.T) {
	c := newCluster(t, "a", "b", "c")
	c.propose("x")
	old := c.leader()
	id := old.Status().ID
	c.mu.Lock()
	c.cut[id] = true
	c.mu.Unlock()
	// The isolated leader cannot commit; its proposal times out or is
	// dropped once it learns of the new leader.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	_, err := old.Propose(ctx, []byte("lost"))
	cancel()
	if err == nil {
		t.Fatal("an isolated leader committed")
	}
	c.propose("y")
	c.mu.Lock()
	c.cut[id] = false
	c.mu.Unlock()
	c.waitSame(2)
	for _, sm := range c.sms {
		if slices.Contains(sm.list(), "lost") {
			t.Fatal("the isolated leader's proposal was applied")
		}
	}
}

func TestGroupJoin(t *testing.T) {
	c := newCluster(t, "a", "b", "c")
	for i := 0; i < 50; i++ {
		c.propose(fmt.Sprintf("c%d", i))
	}
	c.start("d", nil)
	add := func(m func(Membership) Membership) {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if l := c.leader(); l != nil {
				if _, err := l.ProposeMembership(context.Background(), m(l.Status().Membership)); err == nil {
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("membership change failed")
	}
	add(func(m Membership) Membership { m.Learners = append(m.Learners, "d"); return m })
	add(func(m Membership) Membership { m.Learners = nil; m.Voters = append(m.Voters, "d"); return m })
	c.waitSame(50)
	if s := c.groups["d"].Status(); !s.Membership.IsVoter("d") {
		t.Fatalf("d: %v", s.Membership)
	}
}

// TestGroupLogDataBounded keeps a log far larger than MaxLogBytes without a
// snapshot: every member holds at most a few times that in memory, and a
// member cut off meanwhile catches up from entries read back from the WAL.
func TestGroupLogDataBounded(t *testing.T) {
	c := newCluster(t)
	c.snapEvery, c.maxLogBytes = 1<<30, 64<<10
	ids := []string{"a", "b", "c"}
	for _, id := range ids {
		c.start(id, &Membership{Voters: ids})
	}
	t.Cleanup(func() {
		for _, id := range ids {
			c.stop(id)
		}
	})
	c.mu.Lock()
	c.cut["c"] = true
	c.mu.Unlock()
	body := strings.Repeat("x", 4096)
	const n = 400 // 1.6 MB of entries
	for i := 0; i < n; i++ {
		c.propose(fmt.Sprintf("%d-%s", i, body))
	}
	held := func(id string) int {
		var b int
		done := make(chan struct{})
		g := c.groups[id]
		if err := g.call(context.Background(), func() { b = g.r.log.dataBytes; close(done) }); err != nil {
			t.Fatal(err)
		}
		<-done
		return b
	}
	for _, id := range []string{"a", "b"} {
		if b := held(id); b > 4*c.maxLogBytes+8192 {
			t.Fatalf("%s holds %d bytes of entries", id, b)
		}
	}
	c.mu.Lock()
	c.cut["c"] = false
	c.mu.Unlock()
	c.waitSame(n)
	if b := held("c"); b > 4*c.maxLogBytes+8192 {
		t.Fatalf("c holds %d bytes of entries", b)
	}
}

// TestGroupFileSnapshots runs a state machine whose snapshots are files: a
// member cut off catches up from one, members restart from theirs, and
// each keeps only its latest image.
func TestGroupFileSnapshots(t *testing.T) {
	c := newCluster(t)
	c.fileSnaps = true
	ids := []string{"a", "b", "c"}
	for _, id := range ids {
		c.start(id, &Membership{Voters: ids})
	}
	t.Cleanup(func() {
		for _, id := range ids {
			c.stop(id)
		}
	})
	c.mu.Lock()
	c.cut["c"] = true
	c.mu.Unlock()
	for i := 0; i < 100; i++ {
		c.propose(fmt.Sprintf("c%d", i))
	}
	c.mu.Lock()
	c.cut["c"] = false
	c.mu.Unlock()
	c.waitSame(100)
	if s := c.groups["c"].Status(); s.Snapshot == 0 {
		t.Fatal("c caught up without a snapshot")
	}
	for _, id := range ids {
		c.stop(id)
	}
	for _, id := range ids {
		c.start(id, nil)
	}
	c.waitSame(100)
	c.propose("after")
	c.waitSame(101)
	for _, id := range ids {
		images, _ := filepath.Glob(filepath.Join(c.dirs[id], "snap", "*.data"))
		if len(images) != 1 {
			t.Fatalf("%s keeps %d snapshot images", id, len(images))
		}
	}
}
