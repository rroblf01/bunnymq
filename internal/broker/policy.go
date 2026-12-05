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
	case "max-priority":
		return "x-max-priority"
	case "overflow":
		return "x-overflow"
	case "queue-mode":
		return "x-queue-mode"
	case "single-active-consumer":
		return "x-single-active-consumer"
	case "alternate-exchange":
		return "alternate-exchange"
	}
	return ""
}

func (v *VHost) policyDefinition(applyTo, name string) model.Table {
	v.mu.RLock()
	policies := make([]Policy, 0, len(v.policies))
	for _, p := range v.policies {
		policies = append(policies, *p)
	}
	v.mu.RUnlock()
	sort.SliceStable(policies, func(i, j int) bool {
		if policies[i].Priority == policies[j].Priority {
			return policies[i].Name < policies[j].Name
		}
		return policies[i].Priority < policies[j].Priority
	})
	out := model.Table{}
	for _, p := range policies {
		if p.ApplyTo != applyTo && p.ApplyTo != "all" {
			continue
		}
		re, err := regexp.Compile(p.Pattern)
		if err != nil || !re.MatchString(name) {
			continue
		}
		for k, val := range p.Definition {
			if mapped := policyKey(k); mapped != "" {
				out[mapped] = val
			}
		}
	}
	return out
}

// SetPolicy creates or replaces a policy and re-applies it to existing queues.
func (v *VHost) SetPolicy(p Policy) *Error {
	if p.Name == "" {
		return errf(CodePreconditionFail, "policy name is required")
	}
	if p.ApplyTo == "" {
		p.ApplyTo = "queues"
	}
	if p.ApplyTo != "queues" && p.ApplyTo != "exchanges" && p.ApplyTo != "all" {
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
	queues := make([]*Queue, 0, len(v.queues))
	for _, q := range v.queues {
		queues = append(queues, q)
	}
	v.mu.Unlock()
	for _, q := range queues {
		q.applyPolicyArgs(v.policyDefinition("queues", q.Name))
	}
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
	queues := make([]*Queue, 0, len(v.queues))
	for _, q := range v.queues {
		queues = append(queues, q)
	}
	v.mu.Unlock()
	for _, q := range queues {
		q.applyPolicyArgs(v.policyDefinition("queues", q.Name))
	}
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

func (v *VHost) applyQueuePolicy(q *Queue) {
	q.applyPolicyArgs(v.policyDefinition("queues", q.Name))
}

func (v *VHost) applyExchangePolicy(e *Exchange) {
	def := v.policyDefinition("exchanges", e.Name)
	if len(def) == 0 {
		return
	}
	e.mu.Lock()
	if e.Args == nil {
		e.Args = model.Table{}
	}
	for k, val := range def {
		e.Args[k] = val
	}
	e.mu.Unlock()
}
