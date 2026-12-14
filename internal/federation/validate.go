package federation

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"strings"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/rtparam"
)

// The runtime parameter components of the federation plugin.
const (
	ComponentUpstream    = "federation-upstream"
	ComponentUpstreamSet = "federation-upstream-set"
	// ComponentFederation is registered by RabbitMQ too, and refuses every
	// value.
	ComponentFederation = "federation"
)

// The policy keys that federate an exchange or a queue.
const (
	PolicyUpstream        = "federation-upstream"
	PolicyUpstreamSet     = "federation-upstream-set"
	PolicyUpstreamPattern = "federation-upstream-pattern"
)

const (
	minMaxHops = 0
	maxMaxHops = 32767
)

// component adapts the Manager to one parameter component.
type component struct {
	m    *Manager
	name string
}

func (c component) Validate(v *broker.VHost, name string, value json.RawMessage, user string) []string {
	return c.m.validate(c.name, name, value, user)
}

func (c component) Notify(v *broker.VHost, name string, value json.RawMessage, user string) {
	c.m.changed(v.Name)
}

func (c component) NotifyClear(v *broker.VHost, name string, user string) {
	c.m.changed(v.Name)
}

func maxHopsCheck(name string, v any) string {
	if n, ok := rtparam.IsInteger(v); ok && n >= minMaxHops && n <= maxMaxHops {
		return ""
	}
	return fmt.Sprintf("%s should be an integer between %d and %d, actually was %s", name, minMaxHops, maxMaxHops, rtparam.Erl(v))
}

// sharedConstraints are the keys an upstream and an upstream set element
// share (rabbit_federation_parameters:shared_validation).
func sharedConstraints() []rtparam.Constraint {
	return []rtparam.Constraint{
		rtparam.Opt("exchange", rtparam.Binary),
		rtparam.Opt("queue", rtparam.Binary),
		rtparam.Opt("consumer-tag", rtparam.Binary),
		rtparam.Opt("prefetch-count", rtparam.Number),
		rtparam.Opt("reconnect-delay", rtparam.NonNegative),
		rtparam.Opt("max-hops", maxHopsCheck),
		rtparam.Opt("expires", rtparam.Number),
		rtparam.Opt("message-ttl", rtparam.Number),
		rtparam.Opt("trust-user-id", rtparam.Boolean),
		rtparam.Opt("ack-mode", rtparam.Enum("no-ack", "on-publish", "on-confirm")),
		rtparam.Opt("resource-cleanup-mode", rtparam.Enum("default", "never")),
		rtparam.Opt("queue-type", rtparam.Enum("classic", "quorum")),
		rtparam.Opt("bind-nowait", rtparam.Boolean),
		rtparam.Opt("channel-use-mode", rtparam.Enum("multiple", "single")),
	}
}

func (m *Manager) validate(componentName, name string, value json.RawMessage, user string) []string {
	switch componentName {
	case ComponentUpstream:
		d, err := rtparam.Parse(value)
		if err != nil {
			return []string{fmt.Sprintf("%s not a list %s", name, string(value))}
		}
		cs := append([]rtparam.Constraint{rtparam.Must("uri", rtparam.URICheck(m.Broker, user))}, sharedConstraints()...)
		return rtparam.Proplist(name, d, cs)
	case ComponentUpstreamSet:
		var elems []json.RawMessage
		if json.Unmarshal(value, &elems) != nil {
			return []string{fmt.Sprintf("%s not a list %s", name, string(value))}
		}
		var out []string
		cs := append([]rtparam.Constraint{rtparam.Must("upstream", rtparam.Binary)}, sharedConstraints()...)
		for _, e := range elems {
			d, err := rtparam.Parse(e)
			if err != nil {
				out = append(out, fmt.Sprintf("%s not a list %s", name, string(e)))
				continue
			}
			out = append(out, rtparam.Proplist(name, d, cs)...)
		}
		return out
	}
	return []string{fmt.Sprintf("name not recognised: %s", rtparam.Erl(name))}
}

// ValidatePolicy checks the federation keys of a policy definition as
// rabbit_federation_parameters:validate_policy does, and returns the reason
// of a refusal or "".
func ValidatePolicy(def model.Table) string {
	var keys []string
	for _, k := range []string{PolicyUpstream, PolicyUpstreamPattern, PolicyUpstreamSet} {
		if _, ok := def[k]; ok {
			keys = append(keys, k)
		}
	}
	if len(keys) >= 2 {
		return "cannot specify federation-upstream, federation-upstream-set or federation-upstream-pattern together"
	}
	if len(keys) == 0 {
		return ""
	}
	k := keys[0]
	s, ok := def[k].(string)
	switch k {
	case PolicyUpstreamSet:
		if !ok {
			return fmt.Sprintf("%s is not a valid federation upstream set name", rtparam.Erl(jsonValue(def[k])))
		}
	case PolicyUpstream:
		if !ok {
			return fmt.Sprintf("%s is not a valid federation upstream name", rtparam.Erl(jsonValue(def[k])))
		}
	case PolicyUpstreamPattern:
		if !ok {
			return fmt.Sprintf("%s is not a valid federation upstream pattern name", rtparam.Erl(jsonValue(def[k])))
		}
		if _, err := regexp.Compile(s); err != nil {
			return fmt.Sprintf("could not compile pattern %s to a regular expression. Error: %s", s, pcreError(s, err))
		}
	}
	return ""
}

// jsonValue maps a policy definition value to the JSON types rtparam.Erl
// renders.
func jsonValue(v any) any {
	data, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var out any
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if d.Decode(&out) != nil {
		return v
	}
	return out
}

// pcreError renders a regular expression error as Erlang's re reports the
// common ones: {"message",Offset}.
func pcreError(pattern string, err error) string {
	var re *syntax.Error
	if errors.As(err, &re) {
		switch re.Code {
		case syntax.ErrMissingParen:
			return fmt.Sprintf("{%q,%d}", "missing )", len(pattern))
		case syntax.ErrUnexpectedParen:
			return fmt.Sprintf("{%q,%d}", "unmatched closing parenthesis", strings.Index(pattern, ")"))
		case syntax.ErrMissingBracket:
			return fmt.Sprintf("{%q,%d}", "missing terminating ] for character class", len(pattern))
		case syntax.ErrMissingRepeatArgument:
			return fmt.Sprintf("{%q,%d}", "quantifier does not follow a repeatable item", 0)
		}
	}
	return fmt.Sprintf("%q", err.Error())
}
