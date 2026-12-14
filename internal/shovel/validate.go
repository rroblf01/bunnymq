// Package shovel implements RabbitMQ's dynamic shovels: runtime parameters of
// the "shovel" component that move messages from a source queue (or
// exchange) to a destination, on this broker or another one, over AMQP
// 0-9-1.
package shovel

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/rtparam"
)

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
	if da, ok := d.First("src-delete-after", "delete-after"); ok {
		if _, isInt := isInteger(da); isInt && d.Str("ack-mode", "") == "no-ack" {
			out = append(out, "Cannot specify 'no-ack' and numerical 'delete-after'")
		}
	}
	if count(d, "dest-exchange", "dest-queue") == 2 {
		out = append(out, "Cannot specify 'dest-exchange' and 'dest-queue'")
	}
	uri := rtparam.URICheck(m.Broker, user)
	constraints := []rtparam.Constraint{
		rtparam.Opt("internal", boolean),
		rtparam.Opt("internal_owner", table),
		rtparam.Opt("reconnect-delay", nonNegative),
		rtparam.Opt("ack-mode", enum("no-ack", "on-publish", "on-confirm")),
		rtparam.Opt("src-protocol", enum("local", "amqp10", "amqp091")),
		rtparam.Opt("dest-protocol", enum("local", "amqp10", "amqp091")),
		rtparam.Must("src-uri", uri),
		rtparam.Opt("src-exchange", binary),
		rtparam.Opt("src-exchange-key", binary),
		rtparam.Opt("src-queue", binary),
		rtparam.Opt("src-queue-args", table),
		rtparam.Opt("src-consumer-args", table),
		rtparam.Opt("src-consumer-name", binary),
		rtparam.Opt("prefetch-count", number),
		rtparam.Opt("src-prefetch-count", number),
		rtparam.Opt("delete-after", deleteAfter),
		rtparam.Opt("src-delete-after", deleteAfter),
		rtparam.Opt("src-delete-after-duration", deleteAfterDuration),
		rtparam.Opt("src-predeclared", boolean),
		rtparam.Must("dest-uri", uri),
		rtparam.Opt("dest-exchange", binary),
		rtparam.Opt("dest-exchange-key", binary),
		rtparam.Opt("dest-queue", queueName),
		rtparam.Opt("dest-queue-args", table),
		rtparam.Opt("add-forward-headers", boolean),
		rtparam.Opt("add-timestamp-header", boolean),
		rtparam.Opt("dest-add-forward-headers", boolean),
		rtparam.Opt("dest-add-timestamp-header", boolean),
		rtparam.Opt("publish-properties", properties),
		rtparam.Opt("dest-publish-properties", properties),
		rtparam.Opt("dest-predeclared", boolean),
	}
	results := rtparam.Proplist(name, d, constraints)
	out = append(out, results...)
	if len(out) == 0 {
		for _, k := range []string{"src-protocol", "dest-protocol"} {
			if d.Str(k, "amqp091") == "amqp10" {
				out = append(out, k+" amqp10 is not supported by BunnyMQ")
			}
		}
	}
	return out
}

func count(d definition, a, b string) int {
	n := 0
	for _, k := range []string{a, b} {
		if v, ok := d.Values[k]; ok && v != nil {
			n++
		}
	}
	return n
}

// definition is a parsed shovel parameter value.
type definition = rtparam.Definition

func parseDefinition(raw json.RawMessage) (definition, error) { return rtparam.Parse(raw) }

var (
	erl         = rtparam.Erl
	isInteger   = rtparam.IsInteger
	binary      = rtparam.Binary
	boolean     = rtparam.Boolean
	number      = rtparam.Number
	nonNegative = rtparam.NonNegative
	queueName   = rtparam.QueueName
	enum        = rtparam.Enum
	table       = rtparam.Table
)
