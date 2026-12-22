package broker

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/raft"
)

// clusterState is the image of the metadata a cluster replicates: unlike
// the Snapshot saved by a single node it has every queue, exchange and
// binding, transient and exclusive ones included, with typed arguments, and
// the users.
type clusterState struct {
	Version     int            `json:"version"`
	ClusterName string         `json:"cluster_name,omitempty"`
	VHosts      []clusterVHost `json:"vhosts"`
	TracedGone  []string       `json:"traced_gone,omitempty"`
	Users       []auth.User    `json:"users,omitempty"`
}

type clusterVHost struct {
	Name             string            `json:"name"`
	Metadata         VHostMetadata     `json:"metadata"`
	Policies         []wirePolicy      `json:"policies,omitempty"`
	OperatorPolicies []wirePolicy      `json:"operator_policies,omitempty"`
	Limits           map[string]int64  `json:"limits,omitempty"`
	Tracing          bool              `json:"tracing,omitempty"`
	Parameters       []Parameter       `json:"parameters,omitempty"`
	Exchanges        []clusterExchange `json:"exchanges,omitempty"`
	Queues           []clusterQueue    `json:"queues,omitempty"`
	Bindings         []clusterBinding  `json:"bindings,omitempty"`
}

type clusterExchange struct {
	Name       string    `json:"name"`
	Type       string    `json:"type"`
	Durable    bool      `json:"durable,omitempty"`
	AutoDelete bool      `json:"auto_delete,omitempty"`
	Internal   bool      `json:"internal,omitempty"`
	Args       wireTable `json:"args"`
}

type clusterQueue struct {
	Name       string    `json:"name"`
	Durable    bool      `json:"durable,omitempty"`
	Exclusive  bool      `json:"exclusive,omitempty"`
	AutoDelete bool      `json:"auto_delete,omitempty"`
	Args       wireTable `json:"args"`
	Owner      string    `json:"owner,omitempty"`
	Kind       string    `json:"kind,omitempty"`
	Home       string    `json:"home,omitempty"`
	Inc        string    `json:"inc,omitempty"`
	Members    []string  `json:"members,omitempty"`
	Initial    []string  `json:"initial,omitempty"`
}

type clusterBinding struct {
	Source     string    `json:"source"`
	Dest       string    `json:"dest"`
	ToExchange bool      `json:"to_exchange,omitempty"`
	Key        string    `json:"key"`
	Args       wireTable `json:"args"`
}

// key identifies a binding for comparing two states.
func (cb clusterBinding) key() string {
	args, _ := json.Marshal(cb.Args.T)
	kind := "q"
	if cb.ToExchange {
		kind = "e"
	}
	return strings.Join([]string{cb.Source, kind, cb.Dest, cb.Key, string(args)}, "\x00")
}

func wirePolicies(ps []Policy) []wirePolicy {
	out := make([]wirePolicy, 0, len(ps))
	for _, p := range ps {
		out = append(out, wirePolicy{Name: p.Name, Pattern: p.Pattern, ApplyTo: p.ApplyTo, Priority: p.Priority, Definition: wireTable{p.Definition}})
	}
	return out
}

func (v *VHost) clusterImage() clusterVHost {
	cv := clusterVHost{Name: v.Name, Metadata: v.Metadata(), Policies: wirePolicies(v.Policies()),
		OperatorPolicies: wirePolicies(v.OperatorPolicies()), Limits: v.Limits(), Tracing: v.Tracing(),
		Parameters: v.Parameters("")}
	exchanges := v.Exchanges()
	slices.SortFunc(exchanges, func(x, y *Exchange) int { return strings.Compare(x.Name, y.Name) })
	for _, e := range exchanges {
		cv.Exchanges = append(cv.Exchanges, clusterExchange{Name: e.Name, Type: e.Type, Durable: e.Durable,
			AutoDelete: e.AutoDelete, Internal: e.Internal, Args: wireTable{e.Args}})
		for _, b := range e.bindingsSnapshot() {
			cb := clusterBinding{Source: e.Name, Key: b.RoutingKey, Args: wireTable{b.Args}}
			if b.Queue != nil {
				cb.Dest = b.Queue.Name
			} else if b.Exchange != nil {
				cb.Dest, cb.ToExchange = b.Exchange.Name, true
			} else {
				continue
			}
			cv.Bindings = append(cv.Bindings, cb)
		}
	}
	queues := v.Queues()
	slices.SortFunc(queues, func(x, y *Queue) int { return strings.Compare(x.Name, y.Name) })
	for _, q := range queues {
		q.mu.Lock()
		owner, home := q.Owner, q.Home
		q.mu.Unlock()
		var members, initial []string
		if q.qq != nil {
			members, initial = q.qq.memberList(), q.qq.initial
		} else if q.stream != nil && q.stream.rep != nil {
			members, initial = q.stream.rep.memberList(), q.stream.rep.initial
		}
		cv.Queues = append(cv.Queues, clusterQueue{Name: q.Name, Durable: q.Durable, Exclusive: q.Exclusive,
			AutoDelete: q.AutoDelete, Args: wireTable{q.Args}, Owner: owner, Kind: q.Kind, Home: home, Inc: q.Inc,
			Members: members, Initial: initial})
	}
	return cv
}

func (b *Broker) clusterImage() clusterState {
	b.mu.RLock()
	st := clusterState{Version: 1, ClusterName: b.clusterName}
	for name := range b.tracedGone {
		st.TracedGone = append(st.TracedGone, name)
	}
	b.mu.RUnlock()
	slices.Sort(st.TracedGone)
	vhosts := b.VHosts()
	slices.SortFunc(vhosts, func(x, y *VHost) int { return strings.Compare(x.Name, y.Name) })
	for _, v := range vhosts {
		st.VHosts = append(st.VHosts, v.clusterImage())
	}
	if b.auth != nil {
		st.Users = b.auth.Users()
		slices.SortFunc(st.Users, func(x, y auth.User) int { return strings.Compare(x.Name, y.Name) })
	}
	return st
}

// restoreImage makes the broker's metadata the image's, changing only what
// differs, so that the queues both have keep their messages and consumers.
func (b *Broker) restoreImage(st clusterState) error {
	actor := quiet(InternalActor)
	b.mu.Lock()
	b.clusterName = st.ClusterName
	b.tracedGone = nil
	for _, name := range st.TracedGone {
		if b.tracedGone == nil {
			b.tracedGone = map[string]bool{}
		}
		b.tracedGone[name] = true
	}
	b.mu.Unlock()

	want := map[string]bool{}
	for _, cv := range st.VHosts {
		want[cv.Name] = true
	}
	for _, v := range b.VHosts() {
		if !want[v.Name] {
			if err := applyVHostDelete(b, &command{Actor: actor, VHost: v.Name}); err != nil {
				return err
			}
		}
	}
	for _, cv := range st.VHosts {
		if err := applyVHostDeclare(b, &command{Actor: actor, VHost: cv.Name}); err != nil {
			return err
		}
		v, ok := b.VHost(cv.Name)
		if !ok {
			return ErrVHostNotFound
		}
		if err := v.restoreImage(actor, cv); err != nil {
			return err
		}
	}
	if b.auth != nil {
		if err := b.auth.Restore(st.Users); err != nil {
			return err
		}
	}
	return b.save()
}

func (v *VHost) restoreImage(actor string, cv clusterVHost) error {
	b := v.broker
	v.mu.Lock()
	v.meta = cv.Metadata
	v.limits = cv.Limits
	v.mu.Unlock()
	v.tracing.Store(cv.Tracing)

	// Parameters, telling their components about each change.
	params := map[string]Parameter{}
	for _, p := range cv.Parameters {
		params[p.Component+"\x00"+p.Name] = p
	}
	for _, p := range v.Parameters("") {
		if _, ok := params[p.Component+"\x00"+p.Name]; !ok {
			v.clearParameter(actor, p.Component, p.Name)
		}
	}
	for _, p := range cv.Parameters {
		if err := applyParamSet(b, &command{Actor: actor, VHost: v.Name, Component: p.Component, Name: p.Name, Value: p.Value}); err != nil {
			return err
		}
	}

	policies := func(ws []wirePolicy) map[string]*Policy {
		m := make(map[string]*Policy, len(ws))
		for _, w := range ws {
			m[w.Name] = &Policy{Name: w.Name, Pattern: w.Pattern, ApplyTo: w.ApplyTo, Priority: w.Priority, Definition: w.Definition.T}
		}
		return m
	}
	v.mu.Lock()
	v.policies = policies(cv.Policies)
	v.opPolicies = policies(cv.OperatorPolicies)
	v.mu.Unlock()

	// Exchanges: those that are gone or changed are deleted, the new ones
	// declared.
	exchanges := map[string]clusterExchange{}
	for _, ce := range cv.Exchanges {
		exchanges[ce.Name] = ce
	}
	for _, e := range v.Exchanges() {
		ce, ok := exchanges[e.Name]
		if ok && ce.Type == e.Type && ce.Durable == e.Durable && ce.AutoDelete == e.AutoDelete && ce.Internal == e.Internal && sameTable(ce.Args.T, e.Args) {
			continue
		}
		if e.Name == "" || strings.HasPrefix(e.Name, "amq.") {
			continue
		}
		if err := applyExchangeDelete(b, &command{Actor: actor, VHost: v.Name, Name: e.Name}); err != nil && !isNotFound(err) {
			return err
		}
	}
	for _, ce := range cv.Exchanges {
		if _, ok := v.Exchange(ce.Name); ok {
			continue
		}
		if err := applyExchangeDeclare(b, &command{Actor: actor, VHost: v.Name, Name: ce.Name, Type: ce.Type,
			Durable: ce.Durable, AutoDelete: ce.AutoDelete, Internal: ce.Internal, Args: ce.Args}); err != nil {
			return err
		}
	}

	// Queues likewise.
	queues := map[string]clusterQueue{}
	for _, cq := range cv.Queues {
		queues[cq.Name] = cq
	}
	for _, q := range v.Queues() {
		cq, ok := queues[q.Name]
		if ok && cq.Durable == q.Durable && cq.Exclusive == q.Exclusive && cq.AutoDelete == q.AutoDelete &&
			sameTable(cq.Args.T, q.Args) && cq.Inc == q.Inc && (len(cq.Members) > 0) == (q.qq != nil || q.replicatedStream) &&
			(q.qq != nil || q.replicatedStream || v.broker.homedHere(cq.Home) == (q.remote == nil)) {
			q.mu.Lock()
			q.Owner = cq.Owner
			q.Home = cq.Home
			q.mu.Unlock()
			if q.qq != nil {
				q.qq.setMembers(cq.Members)
			}
			continue
		}
		v.removeQueue(actor, q.Name)
	}
	for _, cq := range cv.Queues {
		if _, ok := v.Queue(cq.Name); ok {
			continue
		}
		if err := applyQueueDeclare(b, &command{Actor: actor, VHost: v.Name, Name: cq.Name, Durable: cq.Durable,
			Exclusive: cq.Exclusive, AutoDelete: cq.AutoDelete, Args: cq.Args, Owner: cq.Owner, Kind: cq.Kind,
			Home: cq.Home, Inc: cq.Inc, Members: cq.Members, Initial: cq.Initial}); err != nil {
			return err
		}
	}
	v.reapplyPolicies()

	// Bindings: the missing ones first, so that removing the others does
	// not auto-delete an exchange the image has.
	have := map[string]clusterBinding{}
	for _, cb := range v.clusterImage().Bindings {
		have[cb.key()] = cb
	}
	wanted := map[string]bool{}
	for _, cb := range cv.Bindings {
		wanted[cb.key()] = true
		if _, ok := have[cb.key()]; ok {
			continue
		}
		c := &command{Actor: actor, VHost: v.Name, Name: cb.Source, Dest: cb.Dest, ToExchange: cb.ToExchange, Key: cb.Key, Args: cb.Args}
		if err := applyBind(b, c); err != nil && !isNotFound(err) {
			return err
		}
	}
	for k, cb := range have {
		if wanted[k] {
			continue
		}
		c := &command{Actor: actor, VHost: v.Name, Name: cb.Source, Dest: cb.Dest, ToExchange: cb.ToExchange, Key: cb.Key, Args: cb.Args}
		if err := applyUnbind(b, c); err != nil && !isNotFound(err) {
			return err
		}
	}
	return nil
}

// homedHere reports whether a queue of that home is held by this node.
func (b *Broker) homedHere(home string) bool {
	return b.remoteLink() == nil || home == "" || home == b.self()
}

// sameTable compares two argument tables by their JSON form.
func sameTable(a, b model.Table) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

func isNotFound(err error) bool {
	var ae *Error
	return errors.As(err, &ae) && ae.Code == CodeNotFound
}

// StateMachine returns the broker's metadata as the state machine of a
// cluster's metadata group.
func (b *Broker) StateMachine() raft.StateMachine { return metaMachine{b} }

type metaMachine struct{ b *Broker }

func (m metaMachine) Apply(e raft.Entry) any {
	if e.Type != raft.EntryNormal {
		return []byte(nil)
	}
	return m.b.ApplyCommand(e.Data)
}

func (m metaMachine) Snapshot() ([]byte, error) { return json.Marshal(m.b.clusterImage()) }

func (m metaMachine) Restore(s *raft.Snapshot) error {
	if len(s.Data) == 0 {
		return nil
	}
	var st clusterState
	if err := json.Unmarshal(s.Data, &st); err != nil {
		return err
	}
	return m.b.restoreImage(st)
}
