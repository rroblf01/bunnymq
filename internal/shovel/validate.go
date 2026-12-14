// Package shovel implements RabbitMQ's dynamic shovels: runtime parameters of
// the "shovel" component that move messages from a source queue (or
// exchange) to a destination, on this broker or another one, over AMQP
// 0-9-1.
package shovel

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
type definition struct {
	keys   []string
	values map[string]any
}

func parseDefinition(raw json.RawMessage) (definition, error) {
	d := definition{values: map[string]any{}}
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
		if _, dup := d.values[k]; !dup {
			d.keys = append(d.keys, k)
		}
		d.values[k] = v
	}
	return d, nil
}

func (d definition) has(k string) bool { _, ok := d.values[k]; return ok }

func (d definition) str(k, def string) string {
	if s, ok := d.values[k].(string); ok {
		return s
	}
	return def
}

func (d definition) boolean(k string, def bool) bool {
	if b, ok := d.values[k].(bool); ok {
		return b
	}
	return def
}

// first returns the first key present of a list (new name, legacy name).
func (d definition) first(keys ...string) (any, bool) {
	for _, k := range keys {
		if v, ok := d.values[k]; ok {
			return v, true
		}
	}
	return nil, false
}

// erl renders a JSON value as Erlang's ~tp prints the term RabbitMQ decodes
// it to.
func erl(v any) string {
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
			parts[i] = erl(e)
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
			parts[i] = erl(k) + " => " + erl(x[k])
		}
		return "#{" + strings.Join(parts, ",") + "}"
	}
	return fmt.Sprint(v)
}

func isInteger(v any) (int64, bool) {
	n, ok := v.(json.Number)
	if !ok || strings.ContainsAny(n.String(), ".eE") {
		return 0, false
	}
	i, err := n.Int64()
	return i, err == nil
}

type check func(name string, v any) string

func binary(name string, v any) string {
	if _, ok := v.(string); ok {
		return ""
	}
	return fmt.Sprintf("%s should be binary, actually was %s", name, erl(v))
}

func boolean(name string, v any) string {
	if _, ok := v.(bool); ok {
		return ""
	}
	return fmt.Sprintf("%s should be boolean, actually was %s", name, erl(v))
}

func number(name string, v any) string {
	if _, ok := v.(json.Number); ok {
		return ""
	}
	return fmt.Sprintf("%s should be a number, actually was %s", name, erl(v))
}

func nonNegative(name string, v any) string {
	if n, ok := v.(json.Number); ok {
		if f, err := n.Float64(); err == nil && f >= 0 {
			return ""
		}
	}
	return fmt.Sprintf("%s should be a non-negative number, actually was %s", name, erl(v))
}

func queueName(name string, v any) string {
	s, ok := v.(string)
	if !ok {
		return binary(name, v)
	}
	if len(s) > 255 {
		return fmt.Sprintf("%s should be less than 255 bytes, actually was %d", name, len(s))
	}
	return ""
}

func enum(options ...string) check {
	return func(name string, v any) string {
		s, ok := v.(string)
		if !ok {
			return binary(name, v)
		}
		if slices.Contains(options, s) {
			return ""
		}
		quoted := make([]string, len(options))
		for i, o := range options {
			quoted[i] = erl(o)
		}
		return fmt.Sprintf("%s should be one of [%s], actually was %s", name, strings.Join(quoted, ","), erl(v))
	}
}

func deleteAfter(name string, v any) string {
	if s, ok := v.(string); ok && (s == "never" || s == "queue-length") {
		return ""
	}
	if n, ok := isInteger(v); ok && n >= 0 {
		return ""
	}
	return fmt.Sprintf(`%s should be a number greater than or equal to 0, "never" or "queue-length", actually was %s`, name, erl(v))
}

func deleteAfterDuration(name string, v any) string {
	if n, ok := isInteger(v); ok && n > 0 {
		return ""
	}
	return fmt.Sprintf("%s should be a positive integer (seconds), actually was %s", name, erl(v))
}

func table(name string, v any) string {
	if _, ok := v.(map[string]any); ok {
		return ""
	}
	if l, ok := v.([]any); ok && len(l) == 0 {
		return ""
	}
	return fmt.Sprintf("%s not a list %s", name, erl(v))
}

// publishProperties are the basic properties a shovel may set.
var publishProperties = []string{"content_type", "content_encoding", "headers", "delivery_mode",
	"priority", "correlation_id", "reply_to", "expiration", "message_id", "timestamp", "type",
	"user_id", "app_id", "cluster_id"}

func properties(name string, v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		if l, ok := v.([]any); ok && len(l) == 0 {
			return ""
		}
		return fmt.Sprintf("%s not a list %s", name, erl(v))
	}
	var unknown []string
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if !slices.Contains(publishProperties, k) {
			unknown = append(unknown, "{"+erl(k)+","+erl(m[k])+"}")
		}
	}
	if len(unknown) > 0 {
		return fmt.Sprintf("Unrecognised terms [%s] in %s", strings.Join(unknown, ","), name)
	}
	return ""
}

type constraint struct {
	key       string
	check     check
	mandatory bool
}

// Validate implements broker.ParameterHandler.
func (m *Manager) Validate(v *broker.VHost, name string, value json.RawMessage, user string) []string {
	d, err := parseDefinition(value)
	if err != nil {
		return []string{fmt.Sprintf("%s not a list %s", name, string(value))}
	}
	var out []string
	// validate_src and validate_dest.
	switch n := count(d, "src-exchange", "src-queue"); n {
	case 0:
		out = append(out, "Must specify 'src-exchange' or 'src-queue'")
	case 2:
		out = append(out, "Cannot specify 'src-exchange' and 'src-queue'")
	}
	if da, ok := d.first("src-delete-after", "delete-after"); ok {
		if _, isInt := isInteger(da); isInt && d.str("ack-mode", "") == "no-ack" {
			out = append(out, "Cannot specify 'no-ack' and numerical 'delete-after'")
		}
	}
	if count(d, "dest-exchange", "dest-queue") == 2 {
		out = append(out, "Cannot specify 'dest-exchange' and 'dest-queue'")
	}
	uri := m.uriCheck(v, user)
	constraints := []constraint{
		{"internal", boolean, false},
		{"internal_owner", table, false},
		{"reconnect-delay", nonNegative, false},
		{"ack-mode", enum("no-ack", "on-publish", "on-confirm"), false},
		{"src-protocol", enum("local", "amqp10", "amqp091"), false},
		{"dest-protocol", enum("local", "amqp10", "amqp091"), false},
		{"src-uri", uri, true},
		{"src-exchange", binary, false},
		{"src-exchange-key", binary, false},
		{"src-queue", binary, false},
		{"src-queue-args", table, false},
		{"src-consumer-args", table, false},
		{"src-consumer-name", binary, false},
		{"prefetch-count", number, false},
		{"src-prefetch-count", number, false},
		{"delete-after", deleteAfter, false},
		{"src-delete-after", deleteAfter, false},
		{"src-delete-after-duration", deleteAfterDuration, false},
		{"src-predeclared", boolean, false},
		{"dest-uri", uri, true},
		{"dest-exchange", binary, false},
		{"dest-exchange-key", binary, false},
		{"dest-queue", queueName, false},
		{"dest-queue-args", table, false},
		{"add-forward-headers", boolean, false},
		{"add-timestamp-header", boolean, false},
		{"dest-add-forward-headers", boolean, false},
		{"dest-add-timestamp-header", boolean, false},
		{"publish-properties", properties, false},
		{"dest-publish-properties", properties, false},
		{"dest-predeclared", boolean, false},
	}
	// rabbit_parameter_validation:proplist collects results in reverse.
	var results []string
	seen := map[string]bool{}
	for _, c := range constraints {
		seen[c.key] = true
		val, ok := d.values[c.key]
		if !ok {
			if c.mandatory {
				results = append([]string{fmt.Sprintf("Key %q not found in %s", c.key, name)}, results...)
			}
			continue
		}
		if p := c.check(c.key, val); p != "" {
			results = append([]string{p}, results...)
		}
	}
	var unknown []string
	for _, k := range sortedKeys(d.values) {
		if !seen[k] {
			unknown = append(unknown, "{"+erl(k)+","+erl(d.values[k])+"}")
		}
	}
	if len(unknown) > 0 {
		results = append([]string{fmt.Sprintf("Unrecognised terms [%s] in %s", strings.Join(unknown, ","), name)}, results...)
	}
	out = append(out, results...)
	if len(out) == 0 {
		for _, k := range []string{"src-protocol", "dest-protocol"} {
			if d.str(k, "amqp091") == "amqp10" {
				out = append(out, k+" amqp10 is not supported by BunnyMQ")
			}
		}
	}
	return out
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func count(d definition, a, b string) int {
	n := 0
	for _, k := range []string{a, b} {
		if v, ok := d.values[k]; ok && v != nil {
			n++
		}
	}
	return n
}

// uriCheck validates a URI or a list of URIs, as rabbit_shovel_util's
// validate_uri_fun for AMQP 0-9-1.
func (m *Manager) uriCheck(v *broker.VHost, user string) check {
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
			if _, ok := m.Broker.VHost(u.VHost); !ok || !m.Broker.Auth().HasVHost(user, u.VHost) {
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
		return fmt.Sprintf("%s should be list, actually was %s", name, erl(val))
	}
}
