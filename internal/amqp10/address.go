package amqp10

import (
	"fmt"
	"net/url"
	"strings"
)

// Addresses follow RabbitMQ 4: the v2 formats
//
//	/queues/:queue                      (source or target)
//	/exchanges/:exchange                (target, empty routing key)
//	/exchanges/:exchange/:routing-key   (target)
//	null                                (target: the anonymous terminus)
//
// and, only with deprecated_features.permit.amqp_address_v1, the RabbitMQ 3
// formats (/queue/:q, /amq/queue/:q, /exchange/:x/:key, /topic/:key and a
// bare queue name).

// destination is where a sender link, or a message on the anonymous
// terminus, publishes.
type destination struct {
	exchange string
	key      string
	// subjectKey routes with the message subject (v1 addresses only).
	subjectKey bool
	// queue is set for /queues/:q, which must exist.
	queue string
}

// errBadAddress is a v2 address that does not parse.
type errBadAddress struct{ addr string }

func (e errBadAddress) Error() string { return e.addr }

// urldecode decodes percent escapes like cow_uri:urldecode: "+" stays.
func urldecode(s string) (string, error) {
	return url.PathUnescape(s)
}

// parseTargetV2 parses a v2 target address.
func parseTargetV2(addr string) (destination, bool) {
	if rest, ok := strings.CutPrefix(addr, "/exchanges/"); ok {
		parts := strings.Split(rest, "/")
		if parts[0] == "" || parts[0] == "amq.default" {
			return destination{}, false
		}
		x, err := urldecode(parts[0])
		if err != nil {
			return destination{}, false
		}
		switch len(parts) {
		case 1:
			return destination{exchange: x}, true
		case 2:
			k, err := urldecode(parts[1])
			if err != nil {
				return destination{}, false
			}
			return destination{exchange: x, key: k}, true
		}
		return destination{}, false
	}
	if rest, ok := strings.CutPrefix(addr, "/queues/"); ok {
		if rest == "" {
			return destination{}, false
		}
		q, err := urldecode(rest)
		if err != nil {
			return destination{}, false
		}
		return destination{key: q, queue: q}, true
	}
	return destination{}, false
}

// isV2Target reports addresses RabbitMQ parses as v2 targets.
func isV2Target(addr string) bool {
	return strings.HasPrefix(addr, "/exchanges/") || strings.HasPrefix(addr, "/queues/")
}

// v1Endpoint is a parsed RabbitMQ 3 address.
type v1Endpoint struct {
	kind     string // queue, amqqueue, exchange, topic
	name     string // queue or exchange name
	key      string
	hasKey   bool
	declared bool // the queue is declared on attach
}

// parseV1 parses a RabbitMQ 3 address (rabbit_routing_parser).
func parseV1(addr string) (v1Endpoint, bool) {
	unescape := func(s string) string {
		if d, err := url.PathUnescape(s); err == nil {
			return d
		}
		return s
	}
	switch {
	case strings.HasPrefix(addr, "/exchange/"):
		rest := strings.TrimPrefix(addr, "/exchange/")
		x, key, hasKey := strings.Cut(rest, "/")
		if x == "" {
			return v1Endpoint{}, false
		}
		return v1Endpoint{kind: "exchange", name: unescape(x), key: unescape(key), hasKey: hasKey && key != ""}, true
	case strings.HasPrefix(addr, "/topic/"):
		return v1Endpoint{kind: "topic", name: "amq.topic", key: unescape(strings.TrimPrefix(addr, "/topic/")), hasKey: true}, true
	case strings.HasPrefix(addr, "/amq/queue/"):
		q := strings.TrimPrefix(addr, "/amq/queue/")
		if q == "" {
			return v1Endpoint{}, false
		}
		return v1Endpoint{kind: "amqqueue", name: unescape(q)}, true
	case strings.HasPrefix(addr, "/queue/"):
		q := strings.TrimPrefix(addr, "/queue/")
		if q == "" {
			return v1Endpoint{}, false
		}
		return v1Endpoint{kind: "queue", name: unescape(q), declared: true}, true
	case addr == "/queue":
		return v1Endpoint{kind: "queue"}, true
	case addr != "" && !strings.HasPrefix(addr, "/"):
		return v1Endpoint{kind: "queue", name: addr, declared: true}, true
	}
	return v1Endpoint{}, false
}

// erlBinary formats a binary as Erlang prints it with a depth limit: at most
// n bytes, then "...".
func erlBinary(s string, n int) string {
	if len(s) > n {
		return fmt.Sprintf("<<%q...>>", s[:n])
	}
	return fmt.Sprintf("<<%q>>", s)
}

// attachRefused formats "Attach refused: {Tag,Rest}" as RabbitMQ's ~tP
// does: the tagged tuple breaks after the tag when it does not fit in 80
// columns.
func attachRefused(tag, rest string) string {
	const prefix = "Attach refused: "
	one := "{" + tag + "," + rest + "}"
	if len(prefix)+len(one) <= 80 {
		return prefix + one
	}
	return prefix + "{" + tag + ",\n" + strings.Repeat(" ", len(prefix)+4) + rest + "}"
}
