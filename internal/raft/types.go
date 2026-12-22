// Package raft is BunnyMQ's Raft consensus core: leader election with
// pre-vote and check-quorum, log replication with flow control, snapshots,
// single-server membership changes with non-voting members, and leadership
// transfer.
//
// The core is deterministic and does no I/O: the caller feeds it time
// (Tick), messages (Step) and proposals, and collects what to persist, send
// and apply with Ready, then calls Advance. Each Ready must be handled in
// order: persist the hard state, entries and snapshot, then send the
// messages, then apply the committed entries.
package raft

import (
	"encoding/binary"
	"errors"
	"slices"
)

// EntryType says what a log entry holds.
type EntryType uint8

const (
	// EntryNormal carries a state machine command.
	EntryNormal EntryType = iota
	// EntryNoop is the entry a new leader appends to commit its term.
	EntryNoop
	// EntryMembership carries an encoded Membership.
	EntryMembership
)

// Entry is one log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// Membership is a group's configuration: the voters, which elect leaders
// and form quorums, and the learners, which only receive the log.
type Membership struct {
	Voters   []string
	Learners []string
}

// IsVoter reports whether id votes.
func (m Membership) IsVoter(id string) bool { return slices.Contains(m.Voters, id) }

// IsMember reports whether id is a voter or a learner.
func (m Membership) IsMember(id string) bool {
	return m.IsVoter(id) || slices.Contains(m.Learners, id)
}

// Members lists the voters and then the learners.
func (m Membership) Members() []string {
	return append(slices.Clone(m.Voters), m.Learners...)
}

func (m Membership) clone() Membership {
	return Membership{Voters: slices.Clone(m.Voters), Learners: slices.Clone(m.Learners)}
}

func (m Membership) normalized() Membership {
	out := m.clone()
	slices.Sort(out.Voters)
	out.Voters = slices.Compact(out.Voters)
	slices.Sort(out.Learners)
	out.Learners = slices.Compact(out.Learners)
	return out
}

// Encode serializes a membership for an EntryMembership entry.
func (m Membership) Encode() []byte {
	var b []byte
	for _, list := range [][]string{m.Voters, m.Learners} {
		b = binary.AppendUvarint(b, uint64(len(list)))
		for _, id := range list {
			b = binary.AppendUvarint(b, uint64(len(id)))
			b = append(b, id...)
		}
	}
	return b
}

// DecodeMembership parses Encode's output.
func DecodeMembership(b []byte) (Membership, error) {
	var m Membership
	for i := 0; i < 2; i++ {
		n, k := binary.Uvarint(b)
		if k <= 0 {
			return m, errCorrupt
		}
		b = b[k:]
		list := make([]string, 0, n)
		for ; n > 0; n-- {
			l, k := binary.Uvarint(b)
			if k <= 0 || uint64(len(b)-k) < l {
				return m, errCorrupt
			}
			list = append(list, string(b[k:k+int(l)]))
			b = b[k+int(l):]
		}
		if i == 0 {
			m.Voters = list
		} else {
			m.Learners = list
		}
	}
	return m, nil
}

// MsgType is a message's kind.
type MsgType uint8

const (
	MsgApp MsgType = iota + 1
	MsgAppResp
	MsgVote
	MsgVoteResp
	MsgPreVote
	MsgPreVoteResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
	MsgTimeoutNow
)

var msgNames = map[MsgType]string{MsgApp: "App", MsgAppResp: "AppResp", MsgVote: "Vote", MsgVoteResp: "VoteResp",
	MsgPreVote: "PreVote", MsgPreVoteResp: "PreVoteResp", MsgHeartbeat: "Heartbeat", MsgHeartbeatResp: "HeartbeatResp",
	MsgSnap: "Snap", MsgTimeoutNow: "TimeoutNow"}

func (t MsgType) String() string { return msgNames[t] }

// Message is what group members send each other.
type Message struct {
	Type MsgType
	From string
	To   string
	Term uint64
	// MsgApp: the entry before Entries. MsgVote, MsgPreVote: the
	// candidate's last entry. MsgAppResp: the last index matched, or the
	// rejected one.
	LogTerm uint64
	Index   uint64
	Entries []Entry
	Commit  uint64
	Reject  bool
	// RejectHint is the follower's last index when it rejects an append.
	RejectHint uint64
	Snapshot   *Snapshot
	// Transfer marks the votes of a leadership transfer, which ignore the
	// voters' leader lease.
	Transfer bool
}

// Snapshot is a state machine image at Index, with the membership then.
// The image is Data, or for a state machine that writes its snapshots as a
// stream (SnapshotWriter) the file File, a path on this node.
type Snapshot struct {
	Index      uint64
	Term       uint64
	Membership Membership
	Data       []byte
	File       string
}

// HardState is what must be persisted before sending messages.
type HardState struct {
	Term   uint64
	Vote   string
	Commit uint64
}

// Role is a member's role in its term.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// Ready is the work the caller must do, in order.
type Ready struct {
	// HardState is set when it changed and must be persisted.
	HardState *HardState
	// Snapshot, when set, replaces the log and the state machine.
	Snapshot *Snapshot
	// Entries must be appended to the log, replacing any persisted
	// entries from Entries[0].Index on.
	Entries []Entry
	// Messages are sent once the above is durable.
	Messages []Message
	// Committed are applied to the state machine, in order.
	Committed []Entry
}

// Empty reports whether there is nothing to do.
func (rd Ready) Empty() bool {
	return rd.HardState == nil && rd.Snapshot == nil && len(rd.Entries) == 0 && len(rd.Messages) == 0 && len(rd.Committed) == 0
}

// Config configures a group member.
type Config struct {
	ID string
	// ElectionTicks is the election timeout in ticks: a follower that
	// hears nothing from a leader for between ElectionTicks and twice it
	// campaigns, and a leader that hears from no quorum for ElectionTicks
	// steps down. HeartbeatTicks is how often a leader sends heartbeats.
	ElectionTicks  int
	HeartbeatTicks int
	// MaxInflight bounds the appends sent and not acknowledged per
	// follower, and MaxMsgBytes the entry bytes per append.
	MaxInflight int
	MaxMsgBytes int
	// MaxInflightBytes bounds the entry bytes sent and not acknowledged
	// per follower (8 MiB by default).
	MaxInflightBytes int
	// LoadEntries, when set, reads persisted entries in [lo, hi) back, at
	// most maxBytes of data but at least one entry. The log then keeps the
	// data of applied entries in memory only up to MaxLogBytes (8 MiB by
	// default) and reads older ones back for members that lag behind.
	LoadEntries func(lo, hi uint64, maxBytes int) ([]Entry, error)
	// DataFrom is the index below which Entries carry no data (it must be
	// read with LoadEntries); zero when they all do.
	DataFrom    uint64
	MaxLogBytes int
	// Rand returns a number in [0, n), for the election timeout; nil uses
	// a fixed sequence (tests should pass their own).
	Rand func(n int) int

	// The persisted state to restart from.
	HardState HardState
	Snapshot  *Snapshot
	Entries   []Entry
	// Bootstrap, for a member with no state, starts a new group with this
	// membership. Members joining an existing group leave it nil and
	// receive the log from the leader.
	Bootstrap *Membership
}

// Status is a member's view of its group.
type Status struct {
	ID        string
	Role      Role
	Term      uint64
	Leader    string
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	// LogBytes is the entry data the log keeps in memory.
	LogBytes int
	// Snapshot is the index of the last snapshot (0 when none).
	Snapshot   uint64
	Membership Membership
	// Match is, on the leader, each member's last replicated index.
	Match map[string]uint64
}

// Errors returned by proposals.
var (
	ErrNotLeader     = errors.New("raft: not the leader")
	ErrTransferring  = errors.New("raft: leadership transfer in progress")
	ErrConfigPending = errors.New("raft: a membership change is in progress")
	ErrBadMembership = errors.New("raft: a membership change must change one member")
	errCorrupt       = errors.New("raft: corrupt membership")
)
