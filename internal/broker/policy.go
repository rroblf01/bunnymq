package broker

import (
	"regexp"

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

// policyDefinition returns the definition of the single policy that applies to
// an object: like RabbitMQ, the matching policy with the highest priority wins
// and policies are never merged. Ties are broken by name.
func (v *VHost) policyDefinition(kind, name, queueType string) (string, model.Table) {
	v.mu.RLock()
	var best *Policy
	for _, p := range v.policies {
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
	v.mu.RUnlock()
	out := model.Table{}
	if best == nil {
		return "", out
	}
	for k, val := range best.Definition {
		if mapped := policyKey(k); mapped != "" {
			out[mapped] = val
		}
	}
	return best.Name, out
}

var validApplyTo = map[string]bool{
	"queues": true, "exchanges": true, "all": true,
	"classic_queues": true, "quorum_queues": true, "streams": true,
}

// SetPolicy creates or replaces a policy and re-applies it to existing queues.
func (v *VHost) SetPolicy(p Policy) *Error {
	if p.Name == "" {
		return errf(CodePreconditionFail, "policy name is required")
	}
	if p.ApplyTo == "" {
		p.ApplyTo = "queues"
	}
	if !validApplyTo[p.ApplyTo] {
		return errf(CodePreconditionFail, "invalid apply-to %q", p.ApplyTo)
	}
	if _, err := regexp.Compile(p.Pattern); err != nil {
		return errf(CodePreconditionFail, "invalid policy pattern: %v", err)
	}
	v.mu.Lock()
	if v.policies == nil {
		v.policies = make(map[string]*Policy)
	}
	v.policies[p.Name] = &p
	v.mu.Unlock()
	v.reapplyPolicies()
	v.broker.save()
	return nil
}

// DeletePolicy removes a policy and re-applies the remaining policies.
func (v *VHost) DeletePolicy(name string) *Error {
	v.mu.Lock()
	if _, ok := v.policies[name]; !ok {
		v.mu.Unlock()
		return errf(CodeNotFound, "policy %q not found", name)
	}
	delete(v.policies, name)
	v.mu.Unlock()
	v.reapplyPolicies()
	v.broker.save()
	return nil
}

// Policies returns all policies in the vhost.
func (v *VHost) Policies() []Policy {
	v.mu.RLock()
	defer v.mu.RUnlock()
	out := make([]Policy, 0, len(v.policies))
	for _, p := range v.policies {
		out = append(out, *p)
	}
	return out
}

func (v *VHost) reapplyPolicies() {
	for _, q := range v.Queues() {
		v.applyQueuePolicy(q)
	}
	for _, e := range v.Exchanges() {
		v.applyExchangePolicy(e)
	}
}

func (v *VHost) applyQueuePolicy(q *Queue) {
	queueType := strArg(q.Args["x-queue-type"])
	if queueType == "" {
		queueType = "classic"
	}
	name, def := v.policyDefinition("queues", q.Name, queueType)
	q.applyPolicyArgs(name, def)
}

func (v *VHost) applyExchangePolicy(e *Exchange) {
	name, def := v.policyDefinition("exchanges", e.Name, "")
	e.mu.Lock()
	e.policyName = name
	e.policyArgs = def
	e.mu.Unlock()
}
