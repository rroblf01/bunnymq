// Package rtparam holds what RabbitMQ's runtime parameter components share:
// parsing a JSON value with its key order, rabbit_parameter_validation's
// checks and messages, and Erlang term rendering for those messages.
package rtparam

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/rroblf01/bunnymq/internal/amqpclient"
	"github.com/rroblf01/bunnymq/internal/broker"
)

// definition is a parsed shovel parameter value, keys in their order.
type Definition struct {
	Keys   []string
	Values map[string]any
}

func Parse(raw json.RawMessage) (Definition, error) {
	d := Definition{Values: map[string]any{}}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return d, fmt.Errorf("not a JSON object")
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return d, err
		}
		k, _ := tok.(string)
		var v any
		if err := dec.Decode(&v); err != nil {
			return d, err
		}
		if _, dup := d.Values[k]; !dup {
			d.Keys = append(d.Keys, k)
		}
		d.Values[k] = v
	}
	return d, nil
}

func (d Definition) Has(k string) bool { _, ok := d.Values[k]; return ok }

func (d Definition) Str(k, def string) string {
	if s, ok := d.Values[k].(string); ok {
		return s
	}
	return def
}

func (d Definition) Bool(k string, def bool) bool {
	if b, ok := d.Values[k].(bool); ok {
		return b
	}
	return def
}

// first returns the first key present of a list (new name, legacy name).
func (d Definition) First(keys ...string) (any, bool) {
	for _, k := range keys {
		if v, ok := d.Values[k]; ok {
			return v, true
		}
	}
	return nil, false
}

// erl renders a JSON value as Erlang's ~tp prints the term RabbitMQ decodes
// it to.
func Erl(v any) string {
	switch x := v.(type) {
	case string:
		return `<<"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(x) + `">>`
	case json.Number:
		if f, err := x.Float64(); err == nil && strings.ContainsAny(x.String(), ".eE") {
			s := strconv.FormatFloat(f, 'g', -1, 64)
			if !strings.ContainsAny(s, ".e") {
				s += ".0"
			}
			return s
		}
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	case nil:
		return "null"
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = Erl(e)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		parts := make([]string, len(keys))
		for i, k := range keys {
			parts[i] = Erl(k) + " => " + Erl(x[k])
		}
		return "#{" + strings.Join(parts, ",") + "}"
	}
	return fmt.Sprint(v)
}

func IsInteger(v any) (int64, bool) {
	n, ok := v.(json.Number)
	if !ok || strings.ContainsAny(n.String(), ".eE") {
		return 0, false
	}
	i, err := n.Int64()
	return i, err == nil
}

type Check func(name string, v any) string

func Binary(name string, v any) string {
	if _, ok := v.(string); ok {
		return ""
	}
	return fmt.Sprintf("%s should be binary, actually was %s", name, Erl(v))
}

func Boolean(name string, v any) string {
	if _, ok := v.(bool); ok {
		return ""
	}
	return fmt.Sprintf("%s should be boolean, actually was %s", name, Erl(v))
}

func Number(name string, v any) string {
	if _, ok := v.(json.Number); ok {
		return ""
	}
	return fmt.Sprintf("%s should be a number, actually was %s", name, Erl(v))
}

func NonNegative(name string, v any) string {
	if n, ok := v.(json.Number); ok {
		if f, err := n.Float64(); err == nil && f >= 0 {
			return ""
		}
	}
	return fmt.Sprintf("%s should be a non-negative number, actually was %s", name, Erl(v))
}

func QueueName(name string, v any) string {
	s, ok := v.(string)
	if !ok {
		return Binary(name, v)
	}
	if len(s) > 255 {
		return fmt.Sprintf("%s should be less than 255 bytes, actually was %d", name, len(s))
	}
	return ""
}

func Enum(options ...string) Check {
	return func(name string, v any) string {
		s, ok := v.(string)
		if !ok {
			return Binary(name, v)
		}
		if slices.Contains(options, s) {
			return ""
		}
		quoted := make([]string, len(options))
		for i, o := range options {
			quoted[i] = Erl(o)
		}
		return fmt.Sprintf("%s should be one of [%s], actually was %s", name, strings.Join(quoted, ","), Erl(v))
	}
}

func Table(name string, v any) string {
	if _, ok := v.(map[string]any); ok {
		return ""
	}
	if l, ok := v.([]any); ok && len(l) == 0 {
		return ""
	}
	return fmt.Sprintf("%s not a list %s", name, Erl(v))
}

func SortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// URICheck validates a URI or a list of URIs, as the shovel and federation
// plugins do for AMQP 0-9-1.
func URICheck(b *broker.Broker, user string) Check {
	one := func(name, raw string) string {
		if len(raw) > 65536 {
			return fmt.Sprintf("%s must not exceed 65536 bytes", name)
		}
		u, err := amqpclient.ParseURI(raw)
		if err != nil {
			return fmt.Sprintf("%q not a valid URI: %s", amqpclient.Redacted(raw), err.Error())
		}
		// The CLI and the broker itself are trusted, as RabbitMQ's internal user.
		if u.Direct && user != broker.InternalActor && user != "rmq-cli" {
			if _, ok := b.VHost(u.VHost); !ok || !b.Auth().HasVHost(user, u.VHost) {
				return fmt.Sprintf("user %q may not connect to vhost %q", user, u.VHost)
			}
		}
		return ""
	}
	return func(name string, val any) string {
		switch x := val.(type) {
		case string:
			return one(name, x)
		case []any:
			if len(x) == 0 {
				return name + " should not be an empty list"
			}
			for _, e := range x {
				s, ok := e.(string)
				if !ok {
					return name + " should be a URI or a list of URIs"
				}
				if p := one(name, s); p != "" {
					return p
				}
			}
			return ""
		}
		return fmt.Sprintf("%s should be list, actually was %s", name, Erl(val))
	}
}

// Constraint is one key of a proplist validation.
type Constraint struct {
	Key       string
	Check     Check
	Mandatory bool
}

// Opt is an optional key of a proplist validation.
func Opt(key string, c Check) Constraint { return Constraint{Key: key, Check: c} }

// Must is a mandatory key of a proplist validation.
func Must(key string, c Check) Constraint { return Constraint{Key: key, Check: c, Mandatory: true} }

// Proplist validates a value as rabbit_parameter_validation:proplist does:
// an "Unrecognised terms" problem first, then the checks' problems in reverse
// order.
func Proplist(name string, d Definition, constraints []Constraint) []string {
	var results []string
	seen := map[string]bool{}
	for _, c := range constraints {
		seen[c.Key] = true
		val, ok := d.Values[c.Key]
		if !ok {
			if c.Mandatory {
				results = append([]string{fmt.Sprintf("Key %q not found in %s", c.Key, name)}, results...)
			}
			continue
		}
		if p := c.Check(c.Key, val); p != "" {
			results = append([]string{p}, results...)
		}
	}
	var unknown []string
	for _, k := range SortedKeys(d.Values) {
		if !seen[k] {
			unknown = append(unknown, "{"+Erl(k)+","+Erl(d.Values[k])+"}")
		}
	}
	if len(unknown) > 0 {
		results = append([]string{fmt.Sprintf("Unrecognised terms [%s] in %s", strings.Join(unknown, ","), name)}, results...)
	}
	return results
}
