package raft

import (
	"fmt"
	"slices"
)

type progressState uint8

const (
	// probe sends one append at a time until the follower's log matches.
	probe progressState = iota
	// replicate streams appends, up to MaxInflight unacknowledged.
	replicate
	// snapshot waits for the follower to install a snapshot.
	snapshot
)

// progress is the leader's view of one member.
type progress struct {
	match, next uint64
	state       progressState
	// paused stops probing until the follower answers or a heartbeat.
	paused bool
	// inflight holds the last index and the data bytes of each
	// unacknowledged append; inflightBytes adds the bytes up.
	inflight      []inflightAppend
	inflightBytes int
	// pendingSnap is the index of the snapshot being installed, and
	// snapElapsed the ticks since it was sent.
	pendingSnap uint64
	snapElapsed int
	// active records that the member answered in the current check-quorum
	// period; progressed that an append was acknowledged since the last
	// heartbeat.
	active     bool
	progressed bool
}

type inflightAppend struct {
	last  uint64
	bytes int
}

func (p *progress) becomeProbe() {
	if p.state == snapshot {
		p.next = max(p.match+1, p.pendingSnap+1)
	} else {
		p.next = p.match + 1
	}
	p.state, p.paused, p.inflight, p.inflightBytes, p.pendingSnap = probe, false, p.inflight[:0], 0, 0
}

func (p *progress) becomeReplicate() {
	p.state, p.paused, p.next, p.inflight, p.inflightBytes = replicate, false, p.match+1, p.inflight[:0], 0
}

// update records an acknowledged index; it reports whether it advanced.
func (p *progress) update(n uint64) bool {
	updated := n > p.match
	if updated {
		p.match = n
		p.paused = false
	}
	p.next = max(p.next, n+1)
	i := 0
	for i < len(p.inflight) && p.inflight[i].last <= n {
		p.inflightBytes -= p.inflight[i].bytes
		i++
	}
	p.inflight = append(p.inflight[:0], p.inflight[i:]...)
	return updated
}

// Raft is one member of a Raft group. It is not safe for concurrent use.
type Raft struct {
	id   string
	cfg  Config
	log  raftLog
	role Role
	term uint64
	vote string
	lead string

	// membership is the latest in the log; memberships lists those in
	// the log after the snapshot, for truncations.
	membership  Membership
	memberships []indexedMembership

	prs   map[string]*progress
	votes map[string]bool

	electionElapsed  int
	heartbeatElapsed int
	randomTimeout    int
	// termStart is the index of the no-op the leader appended.
	termStart uint64

	transferee      string
	transferElapsed int

	msgs     []Message
	prevHard HardState
	seq      int
}

type indexedMembership struct {
	index uint64
	m     Membership
}

// New creates a member from its persisted state.
func New(cfg Config) (*Raft, error) {
	if cfg.ID == "" {
		return nil, fmt.Errorf("raft: empty member id")
	}
	if cfg.ElectionTicks <= 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 1
	}
	if cfg.HeartbeatTicks >= cfg.ElectionTicks {
		return nil, fmt.Errorf("raft: heartbeat ticks must be fewer than election ticks")
	}
	if cfg.MaxInflight <= 0 {
		cfg.MaxInflight = 256
	}
	if cfg.MaxMsgBytes <= 0 {
		cfg.MaxMsgBytes = 1 << 20
	}
	if cfg.MaxInflightBytes <= 0 {
		cfg.MaxInflightBytes = 8 << 20
	}
	if cfg.MaxLogBytes <= 0 {
		cfg.MaxLogBytes = 8 << 20
	}
	r := &Raft{id: cfg.ID, cfg: cfg, prs: map[string]*progress{}, votes: map[string]bool{}}
	r.log.load = cfg.LoadEntries
	if r.cfg.Rand == nil {
		r.cfg.Rand = func(n int) int { r.seq = (r.seq*1103515245 + 12345) & 0x7fffffff; return r.seq % n }
	}
	if s := cfg.Snapshot; s != nil {
		r.log.snap = s
		r.log.commit, r.log.applied = s.Index, s.Index
		r.membership = s.Membership.normalized()
	}
	r.log.entries = append([]Entry(nil), cfg.Entries...)
	r.log.dataBytes = dataSize(r.log.entries)
	r.log.dataFrom = cfg.DataFrom
	if len(r.log.entries) > 0 && r.log.entries[0].Index != r.log.firstIndex() {
		return nil, fmt.Errorf("raft: entries start at %d, after a snapshot at %d", r.log.entries[0].Index, r.log.snapIndex())
	}
	r.log.unstable = r.log.lastIndex() + 1
	for _, e := range r.log.entries {
		if e.Type == EntryMembership {
			if err := r.noteMembership(e); err != nil {
				return nil, err
			}
		}
	}
	r.term, r.vote = cfg.HardState.Term, cfg.HardState.Vote
	if c := cfg.HardState.Commit; c > r.log.commit {
		if c > r.log.lastIndex() {
			return nil, fmt.Errorf("raft: commit %d beyond the last index %d", c, r.log.lastIndex())
		}
		r.log.commit = c
	}
	r.prevHard = r.hardState()
	if cfg.Bootstrap != nil && r.log.lastIndex() == 0 && r.term == 0 {
		m := cfg.Bootstrap.normalized()
		e := Entry{Index: 1, Term: 1, Type: EntryMembership, Data: m.Encode()}
		r.log.append([]Entry{e})
		r.term = 1
		r.log.commit = 1
		if err := r.noteMembership(e); err != nil {
			return nil, err
		}
	}
	r.becomeFollower(r.term, "")
	return r, nil
}

// ID returns the member's id.
func (r *Raft) ID() string { return r.id }

func (r *Raft) hardState() HardState {
	return HardState{Term: r.term, Vote: r.vote, Commit: r.log.commit}
}

func (r *Raft) quorum() int { return len(r.membership.Voters)/2 + 1 }

func (r *Raft) isVoter() bool { return r.membership.IsVoter(r.id) }

// Status reports the member's state.
func (r *Raft) Status() Status {
	s := Status{ID: r.id, Role: r.role, Term: r.term, Leader: r.lead, Commit: r.log.commit, Applied: r.log.applied,
		LastIndex: r.log.lastIndex(), LogBytes: r.log.dataBytes, Membership: r.membership.clone()}
	if r.role == Leader {
		s.Match = map[string]uint64{}
		for id, p := range r.prs {
			s.Match[id] = p.match
		}
	}
	return s
}

// ---- roles -----------------------------------------------------------------

func (r *Raft) reset(term uint64) {
	if term != r.term {
		r.term, r.vote = term, ""
	}
	r.lead = ""
	r.electionElapsed, r.heartbeatElapsed = 0, 0
	r.randomTimeout = r.cfg.ElectionTicks + r.cfg.Rand(r.cfg.ElectionTicks)
	clear(r.votes)
	r.transferee, r.transferElapsed = "", 0
	r.resetProgress()
}

func (r *Raft) resetProgress() {
	clear(r.prs)
	for _, id := range r.membership.Members() {
		p := &progress{next: r.log.lastIndex() + 1}
		if id == r.id {
			p.match = r.log.lastIndex()
		}
		r.prs[id] = p
	}
}

func (r *Raft) becomeFollower(term uint64, lead string) {
	r.reset(term)
	r.role, r.lead = Follower, lead
}

func (r *Raft) becomePreCandidate() {
	clear(r.votes)
	r.role, r.lead = PreCandidate, ""
}

func (r *Raft) becomeCandidate() {
	r.reset(r.term + 1)
	r.role, r.vote = Candidate, r.id
}

func (r *Raft) becomeLeader() {
	r.reset(r.term)
	r.role, r.lead = Leader, r.id
	for _, p := range r.prs {
		p.active = true
	}
	r.appendEntries(Entry{Type: EntryNoop})
	r.termStart = r.log.lastIndex()
}

func (r *Raft) campaign(pre, transfer bool) {
	if !r.isVoter() {
		return
	}
	term := r.term + 1
	voteType := MsgPreVote
	if pre {
		r.becomePreCandidate()
	} else {
		r.becomeCandidate()
		term, voteType = r.term, MsgVote
	}
	r.votes[r.id] = true
	if r.tally() {
		return
	}
	for _, id := range r.membership.Voters {
		if id != r.id {
			r.send(Message{Type: voteType, To: id, Term: term, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm(), Transfer: transfer})
		}
	}
}

// tally counts the votes; it acts and reports true when the election is
// decided.
func (r *Raft) tally() bool {
	granted, rejected := 0, 0
	for _, id := range r.membership.Voters {
		if v, ok := r.votes[id]; ok {
			if v {
				granted++
			} else {
				rejected++
			}
		}
	}
	switch {
	case granted >= r.quorum():
		if r.role == PreCandidate {
			r.campaign(false, false)
		} else {
			r.becomeLeader()
			r.broadcastAppend(true)
		}
		return true
	case rejected >= r.quorum():
		r.becomeFollower(r.term, "")
		return true
	}
	return false
}

// ---- time ------------------------------------------------------------------

// Tick advances the member's clock by one tick.
func (r *Raft) Tick() {
	r.electionElapsed++
	if r.role != Leader {
		if r.electionElapsed >= r.randomTimeout && r.isVoter() {
			r.electionElapsed = 0
			r.campaign(true, false)
		}
		return
	}
	for id, p := range r.prs {
		if id != r.id && p.state == snapshot {
			p.snapElapsed++
		}
	}
	if r.transferee != "" {
		r.transferElapsed++
		if r.transferElapsed >= r.cfg.ElectionTicks {
			r.transferee, r.transferElapsed = "", 0
		}
	}
	if r.electionElapsed >= r.cfg.ElectionTicks {
		r.electionElapsed = 0
		if !r.checkQuorum() {
			r.becomeFollower(r.term, "")
			return
		}
	}
	r.heartbeatElapsed++
	if r.heartbeatElapsed >= r.cfg.HeartbeatTicks {
		r.heartbeatElapsed = 0
		r.broadcastHeartbeat()
	}
}

// checkQuorum reports whether a quorum of voters answered since the last
// check, and starts a new period.
func (r *Raft) checkQuorum() bool {
	n := 0
	for _, id := range r.membership.Voters {
		if p := r.prs[id]; p != nil && (id == r.id || p.active) {
			n++
		}
	}
	for _, p := range r.prs {
		p.active = false
	}
	return n >= r.quorum()
}

// ---- messages --------------------------------------------------------------

func (r *Raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

// Step processes a message from another member.
func (r *Raft) Step(m Message) {
	switch {
	case m.Term > r.term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			// A member that heard from a leader within the election
			// timeout ignores candidates, so a partitioned member cannot
			// disrupt the group when it comes back.
			if !m.Transfer && r.lead != "" && r.electionElapsed < r.cfg.ElectionTicks {
				return
			}
		}
		switch {
		case m.Type == MsgPreVote:
			// A pre-vote does not change the term.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// Granted pre-votes carry the term the candidate will use.
		case m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap:
			r.becomeFollower(m.Term, m.From)
		default:
			r.becomeFollower(m.Term, "")
		}
	case m.Term < r.term:
		switch m.Type {
		case MsgApp, MsgHeartbeat:
			// Tell a stale leader about the new term.
			r.send(Message{Type: MsgAppResp, To: m.From})
		case MsgPreVote:
			r.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgVote, MsgPreVote:
		canVote := r.vote == m.From || (r.vote == "" && r.lead == "") || (m.Type == MsgPreVote && m.Term > r.term)
		resp := MsgVoteResp
		if m.Type == MsgPreVote {
			resp = MsgPreVoteResp
		}
		if canVote && r.log.isUpToDate(m.Index, m.LogTerm) {
			r.send(Message{Type: resp, To: m.From, Term: m.Term})
			if m.Type == MsgVote {
				r.electionElapsed = 0
				r.vote = m.From
			}
		} else {
			r.send(Message{Type: resp, To: m.From, Reject: true})
		}
		return
	}

	switch r.role {
	case Leader:
		r.stepLeader(m)
	case PreCandidate, Candidate:
		r.stepCandidate(m)
	default:
		r.stepFollower(m)
	}
}

func (r *Raft) stepLeader(m Message) {
	p := r.prs[m.From]
	if p == nil {
		return
	}
	switch m.Type {
	case MsgAppResp:
		p.active = true
		if m.Reject {
			// The follower's log does not match at m.Index: retry from its
			// last index, or one before. Rejects of older appends are stale.
			switch {
			case p.state == replicate && m.Index > p.match:
				p.becomeProbe()
			case p.state == probe && m.Index == p.next-1:
			default:
				return
			}
			p.next = max(min(m.Index, m.RejectHint+1), p.match+1)
			p.paused = false
			r.sendAppend(m.From, false)
			return
		}
		if p.update(m.Index) {
			p.progressed = true
			switch {
			case p.state == probe:
				p.becomeReplicate()
			case p.state == snapshot && p.match >= p.pendingSnap:
				p.becomeProbe()
				p.becomeReplicate()
			}
			if r.maybeCommit() {
				r.broadcastAppend(true)
			} else {
				for r.sendAppend(m.From, false) {
				}
			}
			if m.From == r.transferee && p.match == r.log.lastIndex() {
				r.send(Message{Type: MsgTimeoutNow, To: m.From})
			}
		}
	case MsgHeartbeatResp:
		p.active = true
		switch {
		case p.state == snapshot:
			if p.snapElapsed >= r.cfg.ElectionTicks {
				// The snapshot was lost: start again.
				p.becomeProbe()
				p.next = p.match + 1
				r.sendAppend(m.From, false)
			}
		case p.state == replicate && p.match < r.log.lastIndex() && !p.progressed:
			// Appends were lost: probe again from the last match.
			p.becomeProbe()
			r.sendAppend(m.From, false)
		case p.match < r.log.lastIndex():
			p.paused = false
			r.sendAppend(m.From, false)
		}
	}
}

func (r *Raft) stepCandidate(m Message) {
	switch m.Type {
	case MsgApp, MsgHeartbeat, MsgSnap:
		r.becomeFollower(m.Term, m.From)
		r.stepFollower(m)
	case MsgPreVoteResp:
		if r.role == PreCandidate {
			r.votes[m.From] = !m.Reject
			r.tally()
		}
	case MsgVoteResp:
		if r.role == Candidate {
			r.votes[m.From] = !m.Reject
			r.tally()
		}
	}
}

func (r *Raft) stepFollower(m Message) {
	switch m.Type {
	case MsgApp:
		r.electionElapsed, r.lead = 0, m.From
		r.handleAppend(m)
	case MsgHeartbeat:
		r.electionElapsed, r.lead = 0, m.From
		if m.Commit <= r.log.lastIndex() {
			r.log.commitTo(m.Commit)
		}
		r.send(Message{Type: MsgHeartbeatResp, To: m.From})
	case MsgSnap:
		r.electionElapsed, r.lead = 0, m.From
		r.handleSnapshot(m)
	case MsgTimeoutNow:
		r.campaign(false, true)
	}
}

func (r *Raft) handleAppend(m Message) {
	if m.Index < r.log.commit {
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.commit})
		return
	}
	if !r.log.matchTerm(m.Index, m.LogTerm) {
		r.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, Reject: true, RejectHint: r.log.lastIndex()})
		return
	}
	last := m.Index + uint64(len(m.Entries))
	if from := r.log.append(m.Entries); from != 0 {
		r.refreshMemberships(from)
	}
	r.log.commitTo(min(m.Commit, last))
	r.send(Message{Type: MsgAppResp, To: m.From, Index: last})
}

func (r *Raft) handleSnapshot(m Message) {
	s := m.Snapshot
	if s == nil || s.Index <= r.log.commit {
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.commit})
		return
	}
	if r.log.matchTerm(s.Index, s.Term) {
		r.log.commitTo(s.Index)
		r.send(Message{Type: MsgAppResp, To: m.From, Index: r.log.lastIndex()})
		return
	}
	r.log.restore(s)
	r.membership = s.Membership.normalized()
	r.memberships = nil
	r.send(Message{Type: MsgAppResp, To: m.From, Index: s.Index})
}

// ---- replication -----------------------------------------------------------

func (r *Raft) appendEntries(ents ...Entry) {
	last := r.log.lastIndex()
	for i := range ents {
		ents[i].Index, ents[i].Term = last+1+uint64(i), r.term
	}
	r.log.append(ents)
	for _, e := range ents {
		if e.Type == EntryMembership {
			if err := r.noteMembership(e); err != nil {
				panic(err)
			}
		}
	}
	if p := r.prs[r.id]; p != nil {
		p.update(r.log.lastIndex())
	}
	r.maybeCommit()
}

// maybeCommit advances the commit index to what a quorum of voters has;
// only entries of the current term are committed by counting.
func (r *Raft) maybeCommit() bool {
	if len(r.membership.Voters) == 0 {
		return false
	}
	matches := make([]uint64, 0, len(r.membership.Voters))
	for _, id := range r.membership.Voters {
		if p := r.prs[id]; p != nil {
			matches = append(matches, p.match)
		} else {
			matches = append(matches, 0)
		}
	}
	slices.Sort(matches)
	idx := matches[len(matches)-r.quorum()]
	if t, _ := r.log.term(idx); idx > r.log.commit && t == r.term {
		r.log.commitTo(idx)
		// A leader removed from the voters leaves once that is committed.
		if !r.isVoter() && r.committedMembership() {
			r.becomeFollower(r.term, "")
		}
		return true
	}
	return false
}

func (r *Raft) committedMembership() bool {
	return len(r.memberships) == 0 || r.memberships[len(r.memberships)-1].index <= r.log.commit
}

// sendAppend sends the next entries to a member; it reports whether it
// sent entries and more could follow.
func (r *Raft) sendAppend(to string, ifEmpty bool) bool {
	p := r.prs[to]
	if p == nil || to == r.id {
		return false
	}
	switch {
	case p.state == snapshot:
		return false
	case p.state == probe && p.paused:
		return false
	case p.state == replicate && (len(p.inflight) >= r.cfg.MaxInflight || p.inflightBytes >= r.cfg.MaxInflightBytes):
		return false
	}
	prev := p.next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok {
		if r.log.snap == nil {
			return false
		}
		p.state, p.pendingSnap, p.snapElapsed, p.inflight, p.inflightBytes = snapshot, r.log.snap.Index, 0, p.inflight[:0], 0
		r.send(Message{Type: MsgSnap, To: to, Snapshot: r.log.snap})
		return false
	}
	ents := r.log.slice(p.next, r.log.lastIndex()+1, r.cfg.MaxMsgBytes)
	if len(ents) == 0 && !ifEmpty && p.state == replicate {
		return false
	}
	r.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Entries: ents, Commit: r.log.commit})
	switch p.state {
	case replicate:
		if len(ents) > 0 {
			last := ents[len(ents)-1].Index
			p.next = last + 1
			p.inflight = append(p.inflight, inflightAppend{last, dataSize(ents)})
			p.inflightBytes += dataSize(ents)
			return p.next <= r.log.lastIndex()
		}
	case probe:
		p.paused = true
	}
	return false
}

func (r *Raft) broadcastAppend(ifEmpty bool) {
	for _, id := range r.membership.Members() {
		if id != r.id {
			r.sendAppend(id, ifEmpty)
		}
	}
}

func (r *Raft) broadcastHeartbeat() {
	for _, id := range r.membership.Members() {
		if p := r.prs[id]; id != r.id && p != nil {
			p.progressed = false
			r.send(Message{Type: MsgHeartbeat, To: id, Commit: min(p.match, r.log.commit)})
		}
	}
}

// ---- proposals -------------------------------------------------------------

// Propose appends a command to the log; it returns the entry's index and
// term. Only the leader accepts proposals.
func (r *Raft) Propose(data []byte) (uint64, uint64, error) {
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if r.transferee != "" {
		return 0, 0, ErrTransferring
	}
	r.appendEntries(Entry{Type: EntryNormal, Data: data})
	r.broadcastAppend(false)
	return r.log.lastIndex(), r.term, nil
}

// ProposeMembership changes the group's membership by one member: adding
// or removing a voter or a learner, or promoting a learner to voter.
func (r *Raft) ProposeMembership(m Membership) (uint64, uint64, error) {
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if r.transferee != "" {
		return 0, 0, ErrTransferring
	}
	// One change at a time, and not before the leader's term has an
	// entry committed (the single-server change fix).
	if !r.committedMembership() || r.log.commit < r.termStart {
		return 0, 0, ErrConfigPending
	}
	m = m.normalized()
	if !oneChange(r.membership, m) {
		return 0, 0, ErrBadMembership
	}
	r.appendEntries(Entry{Type: EntryMembership, Data: m.Encode()})
	r.broadcastAppend(false)
	return r.log.lastIndex(), r.term, nil
}

// oneChange reports whether b differs from a by one member's role.
func oneChange(a, b Membership) bool {
	if len(b.Voters) == 0 {
		return false
	}
	role := func(m Membership, id string) int {
		switch {
		case m.IsVoter(id):
			return 2
		case slices.Contains(m.Learners, id):
			return 1
		}
		return 0
	}
	ids := map[string]bool{}
	for _, id := range append(a.Members(), b.Members()...) {
		if role(a, id) != role(b, id) {
			ids[id] = true
		}
	}
	return len(ids) == 1
}

// noteMembership switches to the membership of an appended entry, as the
// single-server change protocol does: members use the latest in their log.
func (r *Raft) noteMembership(e Entry) error {
	m, err := DecodeMembership(e.Data)
	if err != nil {
		return err
	}
	m = m.normalized()
	r.memberships = append(r.memberships, indexedMembership{e.Index, m})
	r.setMembership(m)
	return nil
}

// refreshMemberships recomputes the membership after the log changed from
// index from on.
func (r *Raft) refreshMemberships(from uint64) {
	i := 0
	for i < len(r.memberships) && r.memberships[i].index < from {
		i++
	}
	r.memberships = r.memberships[:i]
	for _, e := range r.log.entries[from-r.log.firstIndex():] {
		if e.Type == EntryMembership {
			if m, err := DecodeMembership(e.Data); err == nil {
				r.memberships = append(r.memberships, indexedMembership{e.Index, m.normalized()})
			}
		}
	}
	m := Membership{}
	if r.log.snap != nil {
		m = r.log.snap.Membership.normalized()
	}
	if n := len(r.memberships); n > 0 {
		m = r.memberships[n-1].m
	}
	r.setMembership(m)
}

func (r *Raft) setMembership(m Membership) {
	r.membership = m
	if r.role != Leader {
		return
	}
	for id := range r.prs {
		if !m.IsMember(id) {
			delete(r.prs, id)
		}
	}
	for _, id := range m.Members() {
		if r.prs[id] == nil {
			r.prs[id] = &progress{next: r.log.lastIndex() + 1, active: true}
		}
	}
}

// membershipAt returns the membership in force at index i.
func (r *Raft) membershipAt(i uint64) Membership {
	m := Membership{}
	if r.log.snap != nil {
		m = r.log.snap.Membership
	}
	for _, im := range r.memberships {
		if im.index <= i {
			m = im.m
		}
	}
	return m.clone()
}

// TransferLeadership asks the leader to hand over to another voter once
// it has the whole log.
func (r *Raft) TransferLeadership(to string) error {
	if r.role != Leader {
		return ErrNotLeader
	}
	if to == r.id || !r.membership.IsVoter(to) {
		return fmt.Errorf("raft: %q is not another voter", to)
	}
	r.transferee, r.transferElapsed = to, 0
	r.electionElapsed = 0
	if r.prs[to].match == r.log.lastIndex() {
		r.send(Message{Type: MsgTimeoutNow, To: to})
	} else {
		r.sendAppend(to, false)
	}
	return nil
}

// Campaign starts an election at once, skipping the pre-vote.
func (r *Raft) Campaign() {
	if r.role != Leader {
		r.campaign(false, true)
	}
}

// ---- ready -----------------------------------------------------------------

// HasReady reports whether Ready has work.
func (r *Raft) HasReady() bool {
	return len(r.msgs) > 0 || r.log.pendingSnap != nil || r.log.unstable <= r.log.lastIndex() ||
		r.log.applied < r.log.commit || r.hardState() != r.prevHard
}

// Ready returns the work to do; call Advance with it once done.
func (r *Raft) Ready() Ready {
	var rd Ready
	if hs := r.hardState(); hs != r.prevHard {
		rd.HardState = &hs
	}
	rd.Snapshot = r.log.pendingSnap
	if r.log.unstable <= r.log.lastIndex() {
		rd.Entries = append([]Entry(nil), r.log.entries[r.log.unstable-r.log.firstIndex():]...)
	}
	if r.log.applied < r.log.commit {
		// A restarted member may have far more committed than fits in
		// memory: apply it in batches.
		rd.Committed = r.log.slice(r.log.applied+1, r.log.commit+1, r.cfg.MaxLogBytes)
	}
	rd.Messages, r.msgs = r.msgs, nil
	return rd
}

// Advance records that a Ready was handled.
func (r *Raft) Advance(rd Ready) {
	if rd.HardState != nil {
		r.prevHard = *rd.HardState
	}
	if rd.Snapshot != nil && r.log.pendingSnap == rd.Snapshot {
		r.log.pendingSnap = nil
	}
	if n := len(rd.Entries); n > 0 {
		last := rd.Entries[n-1]
		if t, ok := r.log.term(last.Index); ok && t == last.Term {
			r.log.unstable = max(r.log.unstable, last.Index+1)
		}
	}
	if n := len(rd.Committed); n > 0 {
		r.log.applied = max(r.log.applied, rd.Committed[n-1].Index)
	}
	r.trimData()
}

// trimData drops the data of applied entries once the log holds more than
// MaxLogBytes of it. A leader first drops only what every member has, and
// what a lagging member still needs only past four times that.
func (r *Raft) trimData() {
	if r.log.load == nil || r.log.dataBytes <= r.cfg.MaxLogBytes {
		return
	}
	upto := r.log.applied
	if r.role == Leader {
		for id, p := range r.prs {
			if id != r.id {
				upto = min(upto, p.match)
			}
		}
		r.log.dropData(upto)
		if r.log.dataBytes <= 4*r.cfg.MaxLogBytes {
			return
		}
		upto = r.log.applied
	}
	r.log.dropData(upto)
}

// Compact records a snapshot of the state machine at index (at most the
// applied index) and drops the log entries it covers.
func (r *Raft) Compact(index uint64, data []byte) error {
	return r.compact(index, data, "")
}

// CompactFile is Compact for a snapshot whose image is the file at path.
func (r *Raft) CompactFile(index uint64, path string) error {
	return r.compact(index, nil, path)
}

func (r *Raft) compact(index uint64, data []byte, file string) error {
	if index > r.log.applied {
		return fmt.Errorf("raft: snapshot %d beyond the applied index %d", index, r.log.applied)
	}
	if index <= r.log.snapIndex() {
		return nil
	}
	t, _ := r.log.term(index)
	s := &Snapshot{Index: index, Term: t, Membership: r.membershipAt(index), Data: data, File: file}
	r.log.compact(s)
	i := 0
	for i < len(r.memberships) && r.memberships[i].index <= index {
		i++
	}
	r.memberships = append([]indexedMembership(nil), r.memberships[i:]...)
	return nil
}

// LastSnapshot returns the last snapshot, or nil.
func (r *Raft) LastSnapshot() *Snapshot { return r.log.snap }
