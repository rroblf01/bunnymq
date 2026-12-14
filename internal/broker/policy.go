package broker

import (
	"regexp"
	"sort"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Policy is a RabbitMQ-style policy applied to matching queues or exchanges.
type Policy struct {
	Name       string      `json:"name"`
	Pattern    string      `json:"pattern"`
	ApplyTo    string      `json:"apply_to"`
	Priority   int         `json:"priority"`
	Definition model.Table `json:"definition"`
}

func policyKey(key string) string {
	switch key {
	case "message-ttl":
		return "x-message-ttl"
	case "expires":
		return "x-expires"
	case "max-length":
		return "x-max-length"
	case "max-length-bytes":
		return "x-max-length-bytes"
	case "dead-letter-exchange":
		return "x-dead-letter-exchange"
	case "dead-letter-routing-key":
		return "x-dead-letter-routing-key"
	case "overflow":
		return "x-overflow"
	case "queue-mode":
		return "x-queue-mode"
	case "alternate-exchange":
		return "alternate-exchange"
	case "consumer-timeout":
		return "x-consumer-timeout"
	case "delivery-limit":
		return "x-delivery-limit"
	case "max-age":
		return "x-max-age"
	case "stream-max-segment-size-bytes":
		return "x-stream-max-segment-size-bytes"
	}
	return ""
}

// policyApplies reports whether a policy's apply-to value covers an object.
// kind is "exchanges" or "queues"; queueType is the queue's x-queue-type.
func policyApplies(applyTo, kind, queueType string) bool {
	switch applyTo {
	case "all":
		return true
	case "exchanges":
		return kind == "exchanges"
	case "queues":
		return kind == "queues"
	case "classic_queues":
		return kind == "queues" && queueType == "classic"
	case "quorum_queues":
		return kind == "queues" && queueType == "quorum"
	case "streams":
		return kind == "queues" && queueType == "stream"
	}
	return false
}

// bestPolicy returns the policy of m that applies to an object: like
// RabbitMQ, the matching policy with the highest priority wins and policies
// are never merged. Ties are broken by name. The caller holds v.mu.
func bestPolicy(m map[string]*Policy, kind, name, queueType string) *Policy {
	var best *Policy
	for _, p := range m {
		if !policyApplies(p.ApplyTo, kind, queueType) {
			continue
		}
		re, err := regexp.Compile(p.Pattern)
		if err != nil || !re.MatchString(name) {
			continue
		}
		if best == nil || p.Priority > best.Priority || (p.Priority == best.Priority && p.Name < best.Name) {
			best = p
		}
	}
	return best
}

// policyArgs maps a policy definition to the queue arguments it sets.
func policyArgs(p *Policy) model.Table {
	out := model.Table{}
	if p != nil {
		for k, val := range p.Definition {
			if mapped := policyKey(k); mapped != "" {
				out[mapped] = val
			}
		}
	}
	return out
}

// appliedPolicies are the user and operator policies that apply to an
// object, with the arguments they set and their effective definition.
type appliedPolicies struct {
	user, operator         string
	userArgs, operatorArgs model.Table
	effective              model.Table
}

// operatorMinKeys are the operator policy keys for which, as in RabbitMQ, the
// lower of the user and operator policy values is effective; for the other
// keys the operator policy's value is.
var operatorMinKeys = map[string]bool{
	"expires": true, "message-ttl": true, "max-length": true, "max-length-bytes": true,
	"max-in-memory-length": true, "max-in-memory-bytes": true, "delivery-limit": true,
}

func (v *VHost) policiesFor(kind, name, queueType string) appliedPolicies {
	v.mu.RLock()
	user := bestPolicy(v.policies, kind, name, queueType)
	var op *Policy
	if kind == "queues" { // operator policies cover only queues
		op = bestPolicy(v.opPolicies, kind, name, queueType)
	}
	v.mu.RUnlock()
	ap := appliedPolicies{userArgs: policyArgs(user), operatorArgs: policyArgs(op), effective: model.Table{}}
	if user != nil {
		ap.user = user.Name
		for k, val := range user.Definition {
			ap.effective[k] = val
		}
	}
	if op != nil {
		ap.operator = op.Name
		for k, val := range op.Definition {
			if cur, ok := ap.effective[k]; ok && operatorMinKeys[k] && intArg(cur) <= intArg(val) {
				continue
			}
			ap.effective[k] = val
		}
	}
	return ap
}

var validApplyTo = map[string]bool{
	"queues": true, "exchanges": true, "all": true,
	"classic_queues": true, "quorum_queues": true, "streams": true,
}

// SetPolicy creates or replaces a policy and re-applies it to existing queues.
func (v *VHost) SetPolicy(p Policy) *Error { return v.setPolicy(p, false) }

// SetOperatorPolicy creates or replaces an operator policy.
func (v *VHost) SetOperatorPolicy(p Policy) *Error { return v.setPolicy(p, true) }

func (v *VHost) setPolicy(p Policy, operator bool) *Error {
	if p.Name == "" {
		return errf(CodePreconditionFail, "policy name is required")
	}
	if p.ApplyTo == "" {
		p.ApplyTo = "all" // RabbitMQ's default
	}
	if !validApplyTo[p.ApplyTo] {
		return errf(CodePreconditionFail, "invalid apply-to %q", p.ApplyTo)
	}
	if _, err := regexp.Compile(p.Pattern); err != nil {
		return errf(CodePreconditionFail, "invalid policy pattern: %v", err)
	}
	return amqpErr(v.broker.exec(&command{Op: opPolicySet, VHost: v.Name, Operator: operator,
		Policy: &wirePolicy{Name: p.Name, Pattern: p.Pattern, ApplyTo: p.ApplyTo, Priority: p.Priority, Definition: wireTable{p.Definition}}}))
}

func applyPolicySet(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	w := c.Policy
	p := &Policy{Name: w.Name, Pattern: w.Pattern, ApplyTo: w.ApplyTo, Priority: w.Priority, Definition: w.Definition.T}
	v.mu.Lock()
	if c.Operator {
		v.opPolicies[p.Name] = p
	} else {
		v.policies[p.Name] = p
	}
	v.mu.Unlock()
	v.reapplyPolicies()
	return b.save()
}

// DeletePolicy removes a policy and re-applies the remaining policies.
func (v *VHost) DeletePolicy(name string) *Error { return v.deletePolicy(name, false) }

// DeleteOperatorPolicy removes an operator policy.
func (v *VHost) DeleteOperatorPolicy(name string) *Error { return v.deletePolicy(name, true) }

func (v *VHost) deletePolicy(name string, operator bool) *Error {
	return amqpErr(v.broker.exec(&command{Op: opPolicyDelete, VHost: v.Name, Name: name, Operator: operator}))
}

func applyPolicyDelete(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	name := c.Name
	m := v.policies
	if c.Operator {
		m = v.opPolicies
	}
	v.mu.Lock()
	if _, ok := m[name]; !ok {
		v.mu.Unlock()
		return errf(CodeNotFound, "policy %q not found", name)
	}
	delete(m, name)
	v.mu.Unlock()
	v.reapplyPolicies()
	return b.save()
}

// Policies returns all policies in the vhost.
func (v *VHost) Policies() []Policy { return v.policyList(v.policies) }

// OperatorPolicies returns all operator policies in the vhost.
func (v *VHost) OperatorPolicies() []Policy { return v.policyList(v.opPolicies) }

func (v *VHost) policyList(m map[string]*Policy) []Policy {
	v.mu.RLock()
	defer v.mu.RUnlock()
	out := make([]Policy, 0, len(m))
	for _, p := range m {
		out = append(out, *p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (v *VHost) reapplyPolicies() {
	for _, q := range v.Queues() {
		v.applyQueuePolicy(q)
	}
	for _, e := range v.Exchanges() {
		v.applyExchangePolicy(e)
	}
	v.broker.notifyChange(Change{Kind: PoliciesChanged, VHost: v.Name})
}

// PolicyDefinition returns the name and definition of the user policy that
// applies to an exchange (kind "exchanges") or a queue ("queues").
func (v *VHost) PolicyDefinition(kind, name, queueType string) (string, model.Table) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	p := bestPolicy(v.policies, kind, name, queueType)
	if p == nil {
		return "", nil
	}
	return p.Name, p.Definition
}

func (v *VHost) applyQueuePolicy(q *Queue) {
	queueType := strArg(q.Args["x-queue-type"])
	if queueType == "" {
		queueType = "classic"
	}
	q.applyPolicyArgs(v.policiesFor("queues", q.Name, queueType))
}

func (v *VHost) applyExchangePolicy(e *Exchange) {
	ap := v.policiesFor("exchanges", e.Name, "")
	e.mu.Lock()
	e.policyName = ap.user
	e.policyArgs = ap.userArgs
	e.mu.Unlock()
}
