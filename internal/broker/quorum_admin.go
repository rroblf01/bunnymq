package broker

import (
	"context"
	"encoding/json"
	"errors"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/rroblf01/bunnymq/internal/raft"
)

// Membership and leadership of replicated quorum queues, as rabbitmq-queues
// manages them.

// Methods of the queue protocol for quorum queue administration.
const (
	mQQStatus     = "q.qq.status"     // call: a member's view of its group
	mQQMembership = "q.qq.membership" // call to the leader: change the voters
	mQQTransfer   = "q.qq.transfer"   // call to the leader: hand over
)

// QuorumMemberStatus is a member's view of its queue's group, as
// rabbitmq-queues quorum_status shows it.
type QuorumMemberStatus struct {
	Node       string `json:"node"`
	State      string `json:"state"`
	Membership string `json:"membership"`
	LastIndex  uint64 `json:"last_index"`
	Applied    uint64 `json:"applied"`
	Commit     uint64 `json:"commit"`
	Snapshot   int64  `json:"snapshot"`
	Term       uint64 `json:"term"`
}

type qqRequest struct {
	VHost  string   `json:"vhost"`
	Queue  string   `json:"queue"`
	Inc    string   `json:"inc,omitempty"`
	Voters []string `json:"voters,omitempty"`
	To     string   `json:"to,omitempty"`
}

func (r *remote) handleQuorum() {
	r.p.HandleCall(mQQStatus, r.onQQStatus)
	r.p.HandleCall(mQQMembership, r.onQQMembership)
	r.p.HandleCall(mQQTransfer, r.onQQTransfer)
	r.p.HandleCall(mStreamPub, r.onStreamPub)
}

// quorumQueue finds a replicated quorum queue.
func (b *Broker) quorumQueue(vhost, name string) (*Queue, *Error) {
	v, ok := b.VHost(vhost)
	if !ok {
		return nil, errf(CodeNotFound, "virtual host '%s' was not found", vhost)
	}
	q, ok := v.Queue(name)
	if !ok {
		return nil, errf(CodeNotFound, "queue '%s' was not found in virtual host '%s'", name, vhost)
	}
	if q.qq == nil {
		return nil, errf(CodePreconditionFail, "queue '%s' in vhost '%s' is not a quorum queue", name, vhost)
	}
	return q, nil
}

func (qf *quorum) localStatus() (QuorumMemberStatus, bool) {
	g, _ := qf.member()
	if g == nil {
		return QuorumMemberStatus{}, false
	}
	st := g.Status()
	out := QuorumMemberStatus{Node: qf.b.self(), State: strings.ToLower(st.Role.String()), Membership: "voter",
		LastIndex: st.LastIndex, Applied: st.Applied, Commit: st.Commit, Snapshot: -1, Term: st.Term}
	if st.Snapshot > 0 {
		out.Snapshot = int64(st.Snapshot)
	}
	if !st.Membership.IsVoter(qf.b.self()) {
		out.Membership = "non_voter"
	}
	return out, true
}

func (r *remote) onQQStatus(_ string, req []byte) ([]byte, error) {
	var qr qqRequest
	if err := json.Unmarshal(req, &qr); err != nil {
		return nil, err
	}
	q, qerr := r.b.quorumQueue(qr.VHost, qr.Queue)
	if qerr != nil {
		return nil, qerr
	}
	st, ok := q.qq.localStatus()
	if !ok {
		return nil, errors.New("not a member")
	}
	return json.Marshal(st)
}

// QuorumStatus returns every member's view of a quorum queue's group.
func (b *Broker) QuorumStatus(vhost, name string) ([]QuorumMemberStatus, *Error) {
	q, err := b.quorumQueue(vhost, name)
	if err != nil {
		return nil, err
	}
	members := q.qq.memberList()
	slices.Sort(members)
	var out []QuorumMemberStatus
	req, _ := json.Marshal(qqRequest{VHost: vhost, Queue: name})
	for _, m := range members {
		if m == b.self() {
			if st, ok := q.qq.localStatus(); ok {
				out = append(out, st)
				continue
			}
		} else if r := b.remoteLink(); r != nil && r.p.Connected(m) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			data, cerr := r.p.Call(ctx, m, mQQStatus, req)
			cancel()
			var st QuorumMemberStatus
			if cerr == nil && json.Unmarshal(data, &st) == nil {
				out = append(out, st)
				continue
			}
		}
		out = append(out, QuorumMemberStatus{Node: m, State: "noconnection"})
	}
	return out, nil
}

// callLeader runs a call on the queue's leader, wherever it is, retrying
// while the leadership moves.
func (b *Broker) callLeader(q *Queue, method string, qr qqRequest) error {
	data, _ := json.Marshal(qr)
	deadline := time.Now().Add(30 * time.Second)
	var last error = errors.New("no leader")
	for time.Now().Before(deadline) {
		leader := q.qq.leaderNode()
		switch {
		case leader == "":
		case leader == b.self():
			_, last = b.remoteLink().handleLocal(method, data)
		default:
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			_, last = b.remoteLink().p.Call(ctx, leader, method, data)
			cancel()
		}
		if last == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
		q.qq.wake()
	}
	return last
}

func (r *remote) handleLocal(method string, data []byte) ([]byte, error) {
	switch method {
	case mQQMembership:
		return r.onQQMembership(r.b.self(), data)
	case mQQTransfer:
		return r.onQQTransfer(r.b.self(), data)
	}
	return nil, errors.New("unknown method " + method)
}

var errNotQQLeader = errors.New("not the queue's leader")

// onQQMembership changes the voters of a group this node leads. A leader
// that is to leave hands over first; the caller then asks the next one.
func (r *remote) onQQMembership(_ string, req []byte) ([]byte, error) {
	var qr qqRequest
	if err := json.Unmarshal(req, &qr); err != nil {
		return nil, err
	}
	q, qerr := r.b.quorumQueue(qr.VHost, qr.Queue)
	if qerr != nil {
		return nil, qerr
	}
	g, _ := q.qq.member()
	if g == nil || g.Status().Role != raft.Leader {
		return nil, errNotQQLeader
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if !slices.Contains(qr.Voters, r.b.self()) {
		for _, m := range qr.Voters {
			if r.p.Connected(m) {
				_ = g.TransferLeadership(ctx, m)
				break
			}
		}
		return nil, errNotQQLeader
	}
	cur := g.Status().Membership.Voters
	if sameSet(cur, qr.Voters) {
		return nil, nil
	}
	if _, err := g.ProposeMembership(ctx, raft.Membership{Voters: qr.Voters}); err != nil {
		return nil, err
	}
	return nil, nil
}

func (r *remote) onQQTransfer(_ string, req []byte) ([]byte, error) {
	var qr qqRequest
	if err := json.Unmarshal(req, &qr); err != nil {
		return nil, err
	}
	q, qerr := r.b.quorumQueue(qr.VHost, qr.Queue)
	if qerr != nil {
		return nil, qerr
	}
	g, _ := q.qq.member()
	if g == nil || g.Status().Role != raft.Leader {
		return nil, errNotQQLeader
	}
	if qr.To == r.b.self() {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := g.TransferLeadership(ctx, qr.To); err != nil {
		return nil, err
	}
	// Wait for the handover, so that the caller sees the new leader.
	for ctx.Err() == nil && g.Status().Role == raft.Leader {
		time.Sleep(20 * time.Millisecond)
	}
	return nil, nil
}

func sameSet(a, b []string) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

// setQueueMembers records a quorum queue's members in the metadata.
func (b *Broker) setQueueMembers(q *Queue, members []string) error {
	return b.exec(&command{Op: opQueueMembers, Actor: InternalActor, VHost: q.VHost.Name, Name: q.Name,
		Inc: q.Inc, Members: members})
}

func applyQueueMembers(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	q, ok := v.Queue(c.Name)
	if !ok || q.Inc != c.Inc || q.qq == nil {
		return errf(CodeNotFound, "queue '%s' was not found in virtual host '%s'", c.Name, v.Name)
	}
	q.qq.setMembers(c.Members)
	return nil
}

// QuorumAddMember adds a node to a quorum queue's members, as
// rabbitmq-queues add_member does. Adding a member twice is not an error.
func (b *Broker) QuorumAddMember(vhost, name, node string) *Error {
	q, qerr := b.quorumQueue(vhost, name)
	if qerr != nil {
		return qerr
	}
	if !slices.Contains(b.runningNodes(), node) {
		return errf(CodePreconditionFail, "node %s is not a member of the cluster", node)
	}
	members := q.qq.memberList()
	if !slices.Contains(members, node) {
		members = append(members, node)
		if err := b.setQueueMembers(q, members); err != nil {
			return amqpErr(err)
		}
	}
	if err := b.callLeader(q, mQQMembership, qqRequest{VHost: vhost, Queue: name, Voters: members}); err != nil {
		return errf(CodeInternalError, "%v", err)
	}
	return nil
}

// QuorumDeleteMember removes a node from a quorum queue's members, as
// rabbitmq-queues delete_member does.
func (b *Broker) QuorumDeleteMember(vhost, name, node string) *Error {
	q, qerr := b.quorumQueue(vhost, name)
	if qerr != nil {
		return qerr
	}
	members := q.qq.memberList()
	if !slices.Contains(members, node) {
		return nil
	}
	rest := slices.DeleteFunc(slices.Clone(members), func(m string) bool { return m == node })
	if len(rest) == 0 {
		return errf(CodePreconditionFail, "cannot remove the last member of queue '%s'", name)
	}
	if err := b.callLeader(q, mQQMembership, qqRequest{VHost: vhost, Queue: name, Voters: rest}); err != nil {
		return errf(CodeInternalError, "%v", err)
	}
	return amqpErr(b.setQueueMembers(q, rest))
}

// QuorumChange is one queue's outcome of grow or shrink.
type QuorumChange struct {
	VHost  string `json:"vhost"`
	Name   string `json:"name"`
	Size   int    `json:"size"`
	Result string `json:"result"`
}

func (b *Broker) quorumQueues(vhostPattern, queuePattern string) []*Queue {
	var out []*Queue
	for _, v := range b.VHosts() {
		if !matches(vhostPattern, v.Name) {
			continue
		}
		for _, q := range v.Queues() {
			if q.qq != nil && matches(queuePattern, q.Name) {
				out = append(out, q)
			}
		}
	}
	return out
}

// matches applies a rabbitmq-queues pattern: a regular expression in
// RabbitMQ; here ".*" and plain names, with shell wildcards.
func matches(pattern, name string) bool {
	if pattern == "" || pattern == ".*" {
		return true
	}
	ok, err := path.Match(strings.ReplaceAll(pattern, ".*", "*"), name)
	return err == nil && ok
}

// QuorumGrow adds node to the quorum queues that lack it: all of them, or
// with "even" those with an even number of members.
func (b *Broker) QuorumGrow(node, strategy, vhostPattern, queuePattern string) []QuorumChange {
	var out []QuorumChange
	for _, q := range b.quorumQueues(vhostPattern, queuePattern) {
		members := q.qq.memberList()
		if slices.Contains(members, node) || strategy == "even" && len(members)%2 != 0 {
			continue
		}
		res := QuorumChange{VHost: q.VHost.Name, Name: q.Name, Size: len(members) + 1, Result: "ok"}
		if err := b.QuorumAddMember(q.VHost.Name, q.Name, node); err != nil {
			res.Size, res.Result = len(members), err.Text
		}
		out = append(out, res)
	}
	return out
}

// QuorumShrink removes node from every quorum queue it is a member of,
// unless it is the last one.
func (b *Broker) QuorumShrink(node, vhostPattern, queuePattern string) []QuorumChange {
	var out []QuorumChange
	for _, q := range b.quorumQueues(vhostPattern, queuePattern) {
		members := q.qq.memberList()
		if !slices.Contains(members, node) {
			continue
		}
		res := QuorumChange{VHost: q.VHost.Name, Name: q.Name, Size: len(members) - 1, Result: "ok"}
		if len(members) == 1 {
			res.Size, res.Result = 1, "error: last member"
		} else if err := b.QuorumDeleteMember(q.VHost.Name, q.Name, node); err != nil {
			res.Size, res.Result = len(members), err.Text
		}
		out = append(out, res)
	}
	return out
}

// QuorumRebalance moves the leaders of quorum queues so that the running
// nodes lead about as many each, and returns how many each leads then.
func (b *Broker) QuorumRebalance() map[string]int {
	queues := b.quorumQueues("", "")
	running := b.runningNodes()
	count := map[string]int{}
	for _, q := range queues {
		count[q.qq.leaderNode()]++
	}
	target := (len(queues) + len(running) - 1) / max(len(running), 1)
	for _, q := range queues {
		leader := q.qq.leaderNode()
		if count[leader] <= target {
			continue
		}
		best := ""
		for _, m := range q.qq.memberList() {
			if slices.Contains(running, m) && count[m] < target && (best == "" || count[m] < count[best]) {
				best = m
			}
		}
		if best == "" {
			continue
		}
		if b.callLeader(q, mQQTransfer, qqRequest{VHost: q.VHost.Name, Queue: q.Name, To: best}) == nil {
			count[leader]--
			count[best]++
		}
	}
	out := map[string]int{}
	for _, q := range queues {
		if l := q.qq.leaderNode(); l != "" {
			out[l]++
		}
	}
	return out
}

// QuorumCritical returns the quorum queues that would lose their majority
// if node stopped.
func (b *Broker) QuorumCritical(node string) []*Queue {
	var out []*Queue
	for _, q := range b.quorumQueues("", "") {
		_, members, online, _ := q.QuorumNodes()
		if len(members) < 2 || !slices.Contains(online, node) {
			continue
		}
		if len(online)-1 < len(members)/2+1 {
			out = append(out, q)
		}
	}
	return out
}
