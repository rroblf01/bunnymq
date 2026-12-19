package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// Replicator replicates metadata commands to every node of a cluster. A
// broker without one is a single node and applies its commands directly.
type Replicator interface {
	// Self is this node's name.
	Self() string
	// Propose replicates a command and waits until this node has applied
	// it, returning the result the leader's state machine produced.
	Propose(ctx context.Context, cmd []byte) ([]byte, error)
}

// SetReplicator makes the broker a cluster member: from then on every
// metadata change is a command replicated by r, and the metadata is no
// longer saved to meta.json, as the replicated log keeps it.
func (b *Broker) SetReplicator(r Replicator) {
	b.mu.Lock()
	b.repl = r
	b.mu.Unlock()
	if b.auth == nil {
		return
	}
	if r == nil {
		b.auth.SetReplicator(nil)
		return
	}
	b.auth.SetReplicator(func(m auth.Mutation) (auth.Outcome, error) {
		res, err := b.execResult(&command{Op: opAuth, Auth: &m})
		if err != nil {
			return auth.Outcome{}, err
		}
		if res.Auth == nil {
			if err := res.err(); err != nil {
				return auth.Outcome{}, err
			}
			return auth.Outcome{}, nil
		}
		return *res.Auth, nil
	})
}

// Clustered reports whether the broker replicates its metadata.
func (b *Broker) Clustered() bool { return b.replicator() != nil }

func (b *Broker) replicator() Replicator {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.repl
}

// self is the name of this node in the commands it originates.
func (b *Broker) self() string {
	if r := b.replicator(); r != nil {
		return r.Self()
	}
	return b.cfg.NodeName
}

// incarnation returns a new queue incarnation in a cluster, where the
// replicated log may be applied again after a restart: a queue deleted and
// declared again under its name must not find the messages of the first.
// A single node needs none.
func (b *Broker) incarnation() string {
	if !b.Clustered() {
		return ""
	}
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

// Metadata command operations.
const (
	opExchangeDeclare = "exchange.declare"
	opExchangeDelete  = "exchange.delete"
	opQueueDeclare    = "queue.declare"
	opQueueDelete     = "queue.delete"
	opBind            = "binding.add"
	opUnbind          = "binding.remove"
	opVHostDeclare    = "vhost.declare"
	opVHostDelete     = "vhost.delete"
	opVHostMetadata   = "vhost.metadata"
	opPolicySet       = "policy.set"
	opPolicyDelete    = "policy.delete"
	opParamSet        = "parameter.set"
	opParamClear      = "parameter.clear"
	opLimits          = "vhost.limits"
	opTracing         = "vhost.tracing"
	opClusterName     = "cluster.name"
	opNodeQueuesDrop  = "node.queues.drop"
	opQueueLeader     = "queue.leader"
	opQueueMembers    = "queue.members"
	opAuth            = "auth"
)

// command is one replicated metadata change. Its fields are shared by the
// operations; each uses those it needs.
type command struct {
	Op     string `json:"op"`
	Origin string `json:"origin,omitempty"`
	Actor  string `json:"actor,omitempty"`
	VHost  string `json:"vhost,omitempty"`
	Name   string `json:"name,omitempty"`

	Type       string    `json:"type,omitempty"`
	Durable    bool      `json:"durable,omitempty"`
	AutoDelete bool      `json:"auto_delete,omitempty"`
	Internal   bool      `json:"internal,omitempty"`
	Exclusive  bool      `json:"exclusive,omitempty"`
	Args       wireTable `json:"args,omitzero"`
	Owner      string    `json:"owner,omitempty"`
	Kind       string    `json:"kind,omitempty"`
	Home       string    `json:"home,omitempty"`
	IfUnused   bool      `json:"if_unused,omitempty"`
	Inc        string    `json:"inc,omitempty"`
	// Members are a replicated quorum queue's nodes, Initial those it was
	// declared with, which start its group from the same membership.
	Members []string `json:"members,omitempty"`
	Initial []string `json:"initial,omitempty"`

	// Bindings: Name is the source exchange, Dest the destination and
	// ToExchange tells an exchange destination from a queue.
	Dest       string `json:"dest,omitempty"`
	ToExchange bool   `json:"to_exchange,omitempty"`
	Key        string `json:"key,omitempty"`

	Metadata  *VHostMetadata   `json:"metadata,omitempty"`
	Policy    *wirePolicy      `json:"policy,omitempty"`
	Operator  bool             `json:"operator,omitempty"`
	Component string           `json:"component,omitempty"`
	Value     json.RawMessage  `json:"value,omitempty"`
	Limits    map[string]int64 `json:"limits,omitempty"`
	On        bool             `json:"on,omitempty"`
	Auth      *auth.Mutation   `json:"auth,omitempty"`
}

// wireTable carries a table in its typed binary form, so that its values
// keep their AMQP types across the wire.
type wireTable struct{ T model.Table }

func (w wireTable) IsZero() bool { return w.T == nil }

func (w wireTable) MarshalJSON() ([]byte, error) {
	return json.Marshal(store.AppendTable(nil, w.T))
}

func (w *wireTable) UnmarshalJSON(b []byte) error {
	var raw []byte
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	t, err := store.DecodeTable(raw)
	if err != nil {
		return err
	}
	w.T = model.Table(t)
	return nil
}

// wirePolicy is a policy with its definition in typed form.
type wirePolicy struct {
	Name       string    `json:"name"`
	Pattern    string    `json:"pattern"`
	ApplyTo    string    `json:"apply_to"`
	Priority   int       `json:"priority"`
	Definition wireTable `json:"definition"`
}

// result is the outcome of a command, as the state machine reports it.
type result struct {
	Kind     string   `json:"kind,omitempty"`
	Code     uint16   `json:"code,omitempty"`
	Text     string   `json:"text,omitempty"`
	Limit    bool     `json:"limit,omitempty"`
	Problems []string `json:"problems,omitempty"`
	// Auth is the outcome of a change to the users.
	Auth *auth.Outcome `json:"auth,omitempty"`
}

const (
	resAMQP       = "amqp"
	resValidation = "validation"
	resNoVHost    = "no_vhost"
	resText       = "text"
)

func resultOf(err error) result {
	var ae *Error
	var ve *ValidationError
	switch {
	case err == nil:
		return result{}
	case errors.As(err, &ae):
		return result{Kind: resAMQP, Code: ae.Code, Text: ae.Text, Limit: ae.LimitExceeded}
	case errors.As(err, &ve):
		return result{Kind: resValidation, Problems: ve.Problems}
	case errors.Is(err, ErrVHostNotFound):
		return result{Kind: resNoVHost}
	default:
		return result{Kind: resText, Text: err.Error()}
	}
}

func (r result) err() error {
	switch r.Kind {
	case "":
		return nil
	case resAMQP:
		return &Error{Code: r.Code, Text: r.Text, LimitExceeded: r.Limit}
	case resValidation:
		return &ValidationError{Problems: r.Problems}
	case resNoVHost:
		return ErrVHostNotFound
	default:
		return errors.New(r.Text)
	}
}

// amqpErr converts a command error to the *Error the AMQP paths return.
func amqpErr(err error) *Error {
	if err == nil {
		return nil
	}
	var ae *Error
	if errors.As(err, &ae) {
		return ae
	}
	if errors.Is(err, ErrVHostNotFound) {
		return errf(CodeNotFound, "%s", err.Error())
	}
	return errf(CodeInternalError, "%s", err.Error())
}

// opHandler applies one operation to the broker's state.
type opHandler func(b *Broker, c *command) error

var ops map[string]opHandler

func init() {
	ops = map[string]opHandler{
		opExchangeDeclare: applyExchangeDeclare,
		opExchangeDelete:  applyExchangeDelete,
		opQueueDeclare:    applyQueueDeclare,
		opQueueDelete:     applyQueueDelete,
		opBind:            applyBind,
		opUnbind:          applyUnbind,
		opVHostDeclare:    applyVHostDeclare,
		opVHostDelete:     applyVHostDelete,
		opVHostMetadata:   applyVHostMetadata,
		opPolicySet:       applyPolicySet,
		opPolicyDelete:    applyPolicyDelete,
		opParamSet:        applyParamSet,
		opParamClear:      applyParamClear,
		opLimits:          applyLimits,
		opTracing:         applyTracing,
		opClusterName:     applyClusterName,
		opNodeQueuesDrop:  applyNodeQueuesDrop,
		opQueueLeader:     applyQueueLeader,
		opQueueMembers:    applyQueueMembers,
	}
}

// exec performs a metadata command: directly on a single node, and through
// the replicated log in a cluster, where every node applies it.
func (b *Broker) exec(c *command) error {
	res, err := b.execResult(c)
	if err != nil {
		return err
	}
	return res.err()
}

func (b *Broker) execResult(c *command) (result, error) {
	c.Origin = b.self()
	data, err := json.Marshal(c)
	if err != nil {
		return result{}, err
	}
	var out []byte
	if r := b.replicator(); r == nil {
		out = b.ApplyCommand(data)
	} else if out, err = r.Propose(context.Background(), data); err != nil {
		return result{}, timeoutError(c, b.self(), err)
	}
	var res result
	if err := json.Unmarshal(out, &res); err != nil {
		return result{}, err
	}
	return res, nil
}

// timeoutError is the error a command that could not be committed fails
// with, in RabbitMQ's words for a metadata store that has no quorum.
func timeoutError(c *command, node string, cause error) *Error {
	switch c.Op {
	case opExchangeDeclare:
		return errf(CodeInternalError, "failed to declare exchange '%s' in vhost '%s' because the operation timed out", c.Name, c.VHost)
	case opQueueDeclare:
		return errf(CodeInternalError, "Could not declare queue '%s' in vhost '%s' on node '%s' because the metadata store operation timed out", c.Name, c.VHost, node)
	case opBind:
		return errf(CodeInternalError, "Could not add binding due to timeout")
	case opUnbind:
		return errf(CodeInternalError, "Could not remove binding due to timeout")
	}
	return errf(CodeInternalError, "the metadata store operation timed out: %v", cause)
}

// ApplyCommand applies a replicated command and returns its encoded result.
// Every node applies every command; only the node that originated it emits
// the events and counts it in its statistics.
func (b *Broker) ApplyCommand(data []byte) []byte {
	var c command
	var res result
	if err := json.Unmarshal(data, &c); err != nil {
		res = resultOf(fmt.Errorf("broker: bad command: %w", err))
	} else if c.Op == opAuth && c.Auth != nil {
		if b.auth == nil {
			res = resultOf(errors.New("broker: no user store"))
		} else {
			o := b.auth.Apply(*c.Auth)
			res.Auth = &o
		}
	} else if h, ok := ops[c.Op]; !ok {
		res = resultOf(fmt.Errorf("broker: unknown command %q", c.Op))
	} else {
		if c.Origin != "" && c.Origin != b.self() {
			c.Actor = quiet(c.Actor)
		}
		res = resultOf(h(b, &c))
	}
	out, _ := json.Marshal(res)
	return out
}

// quietPrefix marks an actor whose events are not emitted: a command
// applied on a node other than the one that originated it.
const quietPrefix = "\x00"

func quiet(actor string) string {
	if isQuiet(actor) {
		return actor
	}
	return quietPrefix + actor
}

func isQuiet(actor string) bool { return strings.HasPrefix(actor, quietPrefix) }

// internalAs is the broker's own actor for the side effects of a command by
// actor, quiet when actor is.
func internalAs(actor string) string {
	if isQuiet(actor) {
		return quiet(InternalActor)
	}
	return InternalActor
}

// commandVHost finds the vhost a command acts on.
func commandVHost(b *Broker, c *command) (*VHost, error) {
	v, ok := b.VHost(c.VHost)
	if !ok {
		return nil, ErrVHostNotFound
	}
	return v, nil
}
