package raft

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"testing"
)

// simNode is a member with what it persisted and its state machine: the
// list of commands applied.
type simNode struct {
	id    string
	r     *Raft
	up    bool
	hs    HardState
	snap  *Snapshot
	ents  []Entry
	state []string
	// applied is the state machine's last applied index.
	applied uint64
}

type envelope struct {
	m  Message
	at int
}

// sim runs a group on a simulated clock and network.
type sim struct {
	t      *testing.T
	rng    *rand.Rand
	nodes  map[string]*simNode
	net    []envelope
	now    int
	drop   float64
	delay  int
	parts  map[string]int // partition of each node; 0 everywhere is healed
	tickEv int            // time units per tick
	// committed records the entry applied at each index, for the state
	// machine safety check; leaders the leader of each term.
	committed map[uint64]Entry
	leaders   map[uint64]string
	// acked are commands known to be committed, by index.
	acked     map[uint64]string
	proposed  int
	snapEvery uint64
	snapsSent int
	crashes   int
	loads     int
}

func newSim(t *testing.T, seed int64, ids ...string) *sim {
	s := &sim{t: t, rng: rand.New(rand.NewSource(seed)), nodes: map[string]*simNode{}, delay: 3, parts: map[string]int{},
		tickEv: 5, committed: map[uint64]Entry{}, leaders: map[uint64]string{}, acked: map[uint64]string{}, snapEvery: 40}
	m := Membership{Voters: ids}
	for _, id := range ids {
		s.start(id, &m)
	}
	return s
}

func (s *sim) config(id string) Config {
	// A log budget of a few bytes drops the data of applied entries at
	// once: every append to a lagging member reads it back from what the
	// member persisted.
	return Config{ID: id, ElectionTicks: 10, HeartbeatTicks: 2, MaxInflight: 8, MaxMsgBytes: 256,
		Rand: s.rng.Intn, MaxLogBytes: 64, LoadEntries: func(lo, hi uint64, maxBytes int) ([]Entry, error) {
			s.loads++
			var out []Entry
			size := 0
			for _, e := range s.nodes[id].ents {
				if e.Index < lo || e.Index >= hi {
					continue
				}
				size += len(e.Data)
				if len(out) > 0 && maxBytes > 0 && size > maxBytes {
					break
				}
				out = append(out, e)
			}
			return out, nil
		}}
}

// start creates or restarts a member from what it persisted.
func (s *sim) start(id string, bootstrap *Membership) {
	n := s.nodes[id]
	if n == nil {
		n = &simNode{id: id}
		s.nodes[id] = n
	}
	cfg := s.config(id)
	cfg.HardState, cfg.Snapshot, cfg.Entries, cfg.Bootstrap = n.hs, n.snap, slices.Clone(n.ents), bootstrap
	r, err := New(cfg)
	if err != nil {
		s.t.Fatal(err)
	}
	n.r, n.up = r, true
	n.state, n.applied = nil, 0
	if n.snap != nil {
		_ = json.Unmarshal(n.snap.Data, &n.state)
		n.applied = n.snap.Index
	}
}

func (s *sim) crash(id string) {
	n := s.nodes[id]
	n.up, n.r = false, nil
}

func (s *sim) connected(a, b string) bool { return s.parts[a] == s.parts[b] }

// handle does a member's Ready work, as a driver would.
func (s *sim) handle(n *simNode) {
	for n.up && n.r.HasReady() {
		rd := n.r.Ready()
		if rd.HardState != nil {
			n.hs = *rd.HardState
		}
		if sn := rd.Snapshot; sn != nil {
			n.snap, n.ents = sn, nil
			n.state = nil
			if err := json.Unmarshal(sn.Data, &n.state); err != nil {
				s.t.Fatal(err)
			}
			n.applied = sn.Index
		}
		if len(rd.Entries) > 0 {
			first := rd.Entries[0].Index
			k := 0
			for k < len(n.ents) && n.ents[k].Index < first {
				k++
			}
			n.ents = append(n.ents[:k], rd.Entries...)
		}
		for _, m := range rd.Messages {
			if s.rng.Float64() < s.drop {
				continue
			}
			s.net = append(s.net, envelope{m, s.now + 1 + s.rng.Intn(s.delay)})
		}
		for _, e := range rd.Committed {
			if e.Index != n.applied+1 {
				s.t.Fatalf("%s applied %d after %d", n.id, e.Index, n.applied)
			}
			if c, ok := s.committed[e.Index]; ok {
				if c.Term != e.Term || string(c.Data) != string(e.Data) {
					s.t.Fatalf("state machine safety: index %d is %d/%q on one member and %d/%q on %s",
						e.Index, c.Term, c.Data, e.Term, e.Data, n.id)
				}
			} else {
				s.committed[e.Index] = e
			}
			if e.Type == EntryNormal {
				n.state = append(n.state, string(e.Data))
				s.acked[e.Index] = string(e.Data)
			}
			n.applied = e.Index
		}
		n.r.Advance(rd)
		if st := n.r.Status(); st.Role == Leader {
			if l, ok := s.leaders[st.Term]; ok && l != n.id {
				s.t.Fatalf("election safety: %s and %s lead term %d", l, n.id, st.Term)
			}
			s.leaders[st.Term] = n.id
		}
		// Snapshot now and then, as the metadata store will.
		if s.snapEvery > 0 && n.applied >= n.r.log.snapIndex()+s.snapEvery {
			data, _ := json.Marshal(n.state)
			if err := n.r.Compact(n.applied, data); err != nil {
				s.t.Fatal(err)
			}
			n.snap = n.r.LastSnapshot()
			k := 0
			for k < len(n.ents) && n.ents[k].Index <= n.snap.Index {
				k++
			}
			n.ents = append([]Entry(nil), n.ents[k:]...)
		}
	}
}

// step advances the clock by one unit: ticks, deliveries, Ready work.
func (s *sim) step() {
	s.now++
	ids := s.ids()
	if s.now%s.tickEv == 0 {
		for _, id := range ids {
			if n := s.nodes[id]; n.up {
				n.r.Tick()
			}
		}
	}
	var due, later []envelope
	for _, e := range s.net {
		if e.at <= s.now {
			due = append(due, e)
		} else {
			later = append(later, e)
		}
	}
	s.net = later
	// Messages arrive in any order, as Raft must allow.
	s.rng.Shuffle(len(due), func(i, j int) { due[i], due[j] = due[j], due[i] })
	for _, e := range due {
		n := s.nodes[e.m.To]
		if n == nil || !n.up || !s.connected(e.m.From, e.m.To) {
			continue
		}
		if e.m.Type == MsgSnap {
			s.snapsSent++
		}
		n.r.Step(e.m)
	}
	for _, id := range ids {
		s.handle(s.nodes[id])
	}
}

func (s *sim) ids() []string {
	ids := make([]string, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (s *sim) run(units int) {
	for i := 0; i < units; i++ {
		s.step()
	}
}

func (s *sim) leader() *simNode {
	var best *simNode
	for _, id := range s.ids() {
		n := s.nodes[id]
		if n.up && n.r.role == Leader && (best == nil || n.r.term > best.r.term) {
			best = n
		}
	}
	return best
}

// propose offers a command to whoever thinks it leads.
func (s *sim) propose() bool {
	l := s.leader()
	if l == nil {
		return false
	}
	s.proposed++
	_, _, err := l.r.Propose([]byte(fmt.Sprintf("c%d", s.proposed)))
	return err == nil
}

// waitLeader runs until a leader is up with its term's entry committed.
func (s *sim) waitLeader(units int) *simNode {
	for i := 0; i < units; i++ {
		if l := s.leader(); l != nil && l.r.log.commit >= l.r.termStart {
			return l
		}
		s.step()
	}
	s.t.Fatalf("no leader after %d units", units)
	return nil
}

// converged checks that every running member applied the same commands,
// and every acknowledged command is there.
func (s *sim) converged(units int) {
	for i := 0; i < units; i++ {
		s.step()
		if s.same() {
			break
		}
	}
	if !s.same() {
		for _, id := range s.ids() {
			n := s.nodes[id]
			if n.up {
				s.t.Logf("%s %v applied=%d state=%d", id, n.r.Status(), n.applied, len(n.state))
			}
		}
		s.t.Fatal("members did not converge")
	}
	var ref *simNode
	for _, id := range s.ids() {
		if n := s.nodes[id]; n.up && n.r.membership.IsMember(id) {
			ref = n
			break
		}
	}
	idx := map[string]bool{}
	for _, c := range ref.state {
		idx[c] = true
	}
	for i, c := range s.acked {
		if !idx[c] {
			s.t.Fatalf("committed command %q at %d was lost", c, i)
		}
	}
}

// applied reports whether a command was applied by some member.
func (s *sim) applied(cmd string) bool {
	for _, c := range s.acked {
		if c == cmd {
			return true
		}
	}
	return false
}

func (s *sim) same() bool {
	var ref *simNode
	for _, id := range s.ids() {
		n := s.nodes[id]
		if !n.up || !n.r.membership.IsMember(id) {
			continue
		}
		if ref == nil {
			ref = n
			continue
		}
		if n.applied != ref.applied || !slices.Equal(n.state, ref.state) {
			return false
		}
	}
	return ref != nil && ref.r.log.commit == ref.r.log.lastIndex()
}

func TestSingleNode(t *testing.T) {
	s := newSim(t, 1, "a")
	l := s.waitLeader(200)
	if l.id != "a" {
		t.Fatal(l.id)
	}
	for i := 0; i < 10; i++ {
		s.propose()
	}
	s.converged(100)
	if len(s.nodes["a"].state) != 10 {
		t.Fatalf("applied %v", s.nodes["a"].state)
	}
}

func TestReplication(t *testing.T) {
	s := newSim(t, 2, "a", "b", "c")
	s.waitLeader(500)
	for i := 0; i < 200; i++ {
		s.propose()
		s.step()
	}
	s.converged(1000)
	for _, n := range s.nodes {
		if len(n.state) != 200 {
			t.Fatalf("%s applied %d", n.id, len(n.state))
		}
	}
}

// A leader cut off from the others steps down within an election timeout
// (check quorum), and the majority elects another.
func TestPartitionedLeaderStepsDown(t *testing.T) {
	s := newSim(t, 3, "a", "b", "c")
	old := s.waitLeader(500)
	s.parts[old.id] = 1
	s.run(200)
	if old.r.role == Leader {
		t.Fatal("a leader without a quorum kept leading")
	}
	l := s.leader()
	if l == nil || l.id == old.id {
		t.Fatal("the majority did not elect a leader")
	}
	// Proposals to the old leader fail; to the new one they commit.
	if _, _, err := old.r.Propose([]byte("x")); err != ErrNotLeader {
		t.Fatal(err)
	}
	s.propose()
	s.parts[old.id] = 0
	s.converged(1000)
}

// A member coming back from a partition does not disturb a working leader
// (pre-vote): the term does not change.
func TestPreVoteKeepsTerm(t *testing.T) {
	s := newSim(t, 4, "a", "b", "c")
	l := s.waitLeader(500)
	var lone string
	for _, id := range s.ids() {
		if id != l.id {
			lone = id
			break
		}
	}
	s.parts[lone] = 1
	s.run(500)
	term := l.r.term
	s.parts[lone] = 0
	s.run(500)
	if l.r.role != Leader || l.r.term != term {
		t.Fatalf("the rejoining member disrupted the leader: %v", l.r.Status())
	}
}

func TestLeadershipTransfer(t *testing.T) {
	s := newSim(t, 5, "a", "b", "c")
	l := s.waitLeader(500)
	for i := 0; i < 20; i++ {
		s.propose()
	}
	to := "a"
	if l.id == "a" {
		to = "b"
	}
	if err := l.r.TransferLeadership(to); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.r.Propose([]byte("x")); err != ErrTransferring {
		t.Fatal(err)
	}
	s.run(100)
	if nl := s.leader(); nl == nil || nl.id != to {
		t.Fatalf("leader is %v", nl)
	}
	s.converged(500)
}

// Members join as learners, catch up (from a snapshot), are promoted and
// others are removed, one change at a time.
func TestMembershipChanges(t *testing.T) {
	s := newSim(t, 6, "a", "b", "c")
	s.snapEvery = 20
	s.waitLeader(500)
	for i := 0; i < 100; i++ {
		s.propose()
		s.step()
	}
	change := func(f func(m Membership) Membership) {
		t.Helper()
		for i := 0; i < 2000; i++ {
			l := s.leader()
			if l != nil {
				_, _, err := l.r.ProposeMembership(f(l.r.membership.clone()))
				if err == nil {
					s.converged(2000)
					return
				}
				if err != ErrConfigPending {
					t.Fatal(err)
				}
			}
			s.step()
		}
		t.Fatal("membership change not accepted")
	}
	s.start("d", nil)
	change(func(m Membership) Membership { m.Learners = append(m.Learners, "d"); return m })
	s.run(500) // the learner may trail the voters a little
	// Proposals made while nobody leads are lost: the learner has all that were
	// committed, which is nearly all of them.
	if d := s.nodes["d"]; len(d.state) != len(s.acked) || len(d.state) < 90 || d.snap == nil {
		t.Fatalf("learner has %d commands (snapshot %v), acked %d, proposed %d, leader last %d", len(d.state), d.snap != nil, len(s.acked), s.proposed, s.leader().r.log.lastIndex())
	}
	if _, _, err := s.leader().r.ProposeMembership(Membership{Voters: []string{"a", "b"}}); err != ErrBadMembership {
		t.Fatalf("two changes at once: %v", err)
	}
	change(func(m Membership) Membership { m.Learners = nil; m.Voters = append(m.Voters, "d"); return m })
	// Remove the leader itself: it steps down once that is committed.
	old := s.leader()
	change(func(m Membership) Membership {
		m.Voters = slices.DeleteFunc(m.Voters, func(id string) bool { return id == old.id })
		return m
	})
	s.run(300)
	nl := s.waitLeader(1000)
	if nl.id == old.id || len(nl.r.membership.Voters) != 3 {
		t.Fatalf("leader %s with %v", nl.id, nl.r.membership)
	}
	for i := 0; i < 20; i++ {
		s.propose()
	}
	s.crash(old.id)
	s.converged(2000)
}

// Random drops, delays, partitions and crashes must never break election
// safety or state machine safety, nor lose a committed command; once
// healed, the group makes progress and converges.
func TestRandomFaults(t *testing.T) {
	seeds := 40
	if testing.Short() {
		seeds = 8
	}
	// RAFT_SEEDS runs more, for longer searches.
	if n, err := strconv.Atoi(os.Getenv("RAFT_SEEDS")); err == nil {
		seeds = n
	}
	first := int64(1)
	if n, err := strconv.Atoi(os.Getenv("RAFT_SEED")); err == nil {
		first, seeds = int64(n), 1
	}
	for seed := first; seed < first+int64(seeds); seed++ {
		ids := []string{"a", "b", "c"}
		if seed%2 == 0 {
			ids = []string{"a", "b", "c", "d", "e"}
		}
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			s := newSim(t, seed, ids...)
			s.drop, s.delay, s.snapEvery = 0.1, 8, 25
			if seed%3 == 0 {
				// No snapshots: lagging members catch up from the log,
				// read back from what was persisted.
				s.snapEvery = 1 << 30
			}
			for i := 0; i < 6000; i++ {
				switch x := s.rng.Intn(1000); {
				case x < 60:
					s.propose()
				case x < 63:
					id := ids[s.rng.Intn(len(ids))]
					if s.nodes[id].up {
						s.crashes++
						s.crash(id)
					} else {
						s.start(id, nil)
					}
				case x < 66:
					for _, id := range ids {
						s.parts[id] = s.rng.Intn(2)
					}
				case x < 70:
					clear(s.parts)
				}
				s.step()
			}
			// Heal everything and check liveness.
			s.drop = 0
			clear(s.parts)
			for _, id := range ids {
				if !s.nodes[id].up {
					s.start(id, nil)
				}
			}
			s.waitLeader(3000)
			// Like a client, retry each command until it commits: a member
			// left with a higher term may still depose the leader once.
			done := 0
			for i := 0; i < 20000 && done < 10; i++ {
				cmd := fmt.Sprintf("h%d", done)
				if s.applied(cmd) {
					done++
					continue
				}
				if i%50 == 0 {
					if l := s.leader(); l != nil {
						_, _, _ = l.r.Propose([]byte(cmd))
					}
				}
				s.step()
			}
			if done < 10 {
				t.Fatalf("only %d of 10 commands committed after healing", done)
			}
			s.converged(5000)
			t.Logf("leaders=%d committed=%d crashes=%d snapshots=%d loads=%d", len(s.leaders), len(s.acked), s.crashes, s.snapsSent, s.loads)
		})
	}
}

func TestMembershipEncoding(t *testing.T) {
	m := Membership{Voters: []string{"rabbit@a", "rabbit@b"}, Learners: []string{"rabbit@c"}}
	got, err := DecodeMembership(m.Encode())
	if err != nil || !slices.Equal(got.Voters, m.Voters) || !slices.Equal(got.Learners, m.Learners) {
		t.Fatalf("%v %v", got, err)
	}
	if _, err := DecodeMembership([]byte{5}); err == nil {
		t.Fatal("decoded garbage")
	}
}

// flush delivers messages with no clock until the network is quiet; deliver
// may change or drop each message.
func (s *sim) flush(deliver func(m Message) (Message, bool)) {
	for i := 0; i < 1000; i++ {
		for _, id := range s.ids() {
			s.handle(s.nodes[id])
		}
		if len(s.net) == 0 {
			return
		}
		q := s.net
		s.net = nil
		for _, e := range q {
			n := s.nodes[e.m.To]
			if n == nil || !n.up {
				continue
			}
			if m, ok := deliver(e.m); ok {
				n.r.Step(m)
			}
		}
	}
	s.t.Fatal("the network did not quiet down")
}

func among(ids ...string) func(m Message) (Message, bool) {
	return func(m Message) (Message, bool) {
		return m, slices.Contains(ids, m.From) && slices.Contains(ids, m.To)
	}
}

// The scenario of figure 8 of the Raft paper: a leader must not commit an
// entry of an earlier term by counting replicas, or a later leader may
// overwrite it after it was applied.
func TestFigure8(t *testing.T) {
	s := newSim(t, 7, "s1", "s2", "s3", "s4", "s5")
	for _, n := range s.nodes {
		n.r.cfg.MaxMsgBytes = 1
	}
	n := func(id string) *Raft { return s.nodes[id].r }
	votes := func(ids ...string) func(m Message) (Message, bool) {
		return func(m Message) (Message, bool) {
			return m, (m.Type == MsgVote || m.Type == MsgVoteResp) && slices.Contains(ids, m.From) && slices.Contains(ids, m.To)
		}
	}
	// s1 leads term 2 and gets X at index 3 to s2 only.
	n("s1").Campaign()
	s.flush(among("s1", "s2", "s3", "s4", "s5"))
	if n("s1").role != Leader {
		t.Fatal("s1 did not win")
	}
	if _, _, err := n("s1").Propose([]byte("X")); err != nil {
		t.Fatal(err)
	}
	s.flush(among("s1", "s2"))
	// s1 crashes; s5 wins term 3 with s3 and s4, its no-op only local.
	s.crash("s1")
	n("s5").Campaign()
	s.flush(votes("s3", "s4", "s5"))
	if n("s5").role != Leader {
		t.Fatal("s5 did not win")
	}
	// s5 crashes; s1 comes back, wins term 4 and replicates X (but not its
	// own no-op) to s3, so X is on a majority.
	s.crash("s5")
	s.start("s1", nil)
	for i := 0; i < 3 && n("s1").role != Leader; i++ {
		n("s1").Campaign()
		s.flush(votes("s1", "s2", "s3", "s4"))
	}
	if n("s1").role != Leader {
		t.Fatal("s1 did not win again")
	}
	beat := func(id string) {
		for i := 0; i < n(id).cfg.HeartbeatTicks; i++ {
			n(id).Tick()
		}
	}
	beat("s1")
	s.flush(func(m Message) (Message, bool) {
		m.Entries = slices.DeleteFunc(slices.Clone(m.Entries), func(e Entry) bool { return e.Index > 3 })
		return m, slices.Contains([]string{"s1", "s2", "s3"}, m.From) && slices.Contains([]string{"s1", "s2", "s3"}, m.To)
	})
	if n("s1").prs["s3"].match != 3 {
		t.Fatalf("X did not reach s3: %v", n("s1").Status())
	}
	if c := n("s1").log.commit; c >= 3 {
		t.Fatalf("s1 committed index %d of an earlier term by counting replicas", c)
	}
	// s1 crashes; s5 comes back and wins with s2, s3 and s4, overwriting X.
	s.crash("s1")
	s.start("s5", nil)
	for i := 0; i < 3 && n("s5").role != Leader; i++ {
		n("s5").Campaign()
		s.flush(votes("s2", "s3", "s4", "s5"))
	}
	if n("s5").role != Leader {
		t.Fatal("s5 did not win again")
	}
	beat("s5")
	s.flush(among("s2", "s3", "s4", "s5"))
	if n("s5").log.commit < 4 {
		t.Fatalf("s5 did not commit: %v", n("s5").Status())
	}
	if s.applied("X") {
		t.Fatal("X was applied and then overwritten")
	}
}
