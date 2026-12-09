package amqp10

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"net/url"
	"regexp"
	"sort"
	"strings"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// The management node implements RabbitMQ 4's HTTP over AMQP 1.0 API
// (rabbit_amqp_management): a link pair attached to /management carries
// requests whose to is the path, subject the method and body an
// amqp-value; responses carry the status code as subject.

const mgmtAddress = "/management"

// mgmtPair is a management link pair: in carries requests, out responses.
type mgmtPair struct {
	name     string
	in, out  *link
	inCount  uint32
	inCredit uint32
	// Outgoing link state (guarded by the session's mu).
	outCount  uint32
	outCredit uint32
	queued    [][]byte // responses waiting for credit
}

func (s *session) attachMgmt(f *frame, l *link) *amqpError {
	props, _ := field(f.Fields, 13).(map[string]any)
	if paired, _ := props["paired"].(bool); !paired {
		return newError(condPreconditionFail, "Link property 'paired' is not set to boolean value 'true'")
	}
	p := s.pairs[l.name]
	if p == nil {
		p = &mgmtPair{name: l.name}
		s.pairs[l.name] = p
	}
	l.mgmt = p
	if !l.role {
		// The client sends requests.
		if p.in != nil {
			return newError(condPreconditionFail, "received invalid attach for management link pair %q", l.name)
		}
		p.in = l
		p.inCount = asUint(field(f.Fields, 9))
		p.inCredit = mgmtLinkCredit
		s.links[l.handle] = l
		_ = s.send(perfAttach, []any{
			l.name, l.handle, true, uint8(1), uint8(0), field(f.Fields, 5), field(f.Fields, 6),
			nil, nil, nil, uint64(s.c.srv.maxMessageSize()), nil, nil, field(f.Fields, 13),
		}, nil)
		s.sendLinkFlow(l, p.inCount, p.inCredit, false)
		return nil
	}
	if p.out != nil {
		return newError(condPreconditionFail, "received invalid attach for management link pair %q", l.name)
	}
	p.out = l
	s.links[l.handle] = l
	_ = s.send(perfAttach, []any{
		l.name, l.handle, false, uint8(1), field(f.Fields, 4), field(f.Fields, 5), field(f.Fields, 6),
		nil, nil, uint32(0), field(f.Fields, 10), nil, nil, field(f.Fields, 13),
	}, nil)
	return nil
}

func (s *session) mgmtFlow(l *link, dcRcv, creditRcv uint32, drain, echo bool) *amqpError {
	p := l.mgmt
	s.mu.Lock()
	defer s.mu.Unlock()
	p.outCredit = dcRcv + creditRcv - p.outCount
	if int32(p.outCredit) < 0 {
		p.outCredit = 0
	}
	for len(p.queued) > 0 && p.outCredit > 0 {
		s.sendResponseLocked(l, p.queued[0])
		p.queued = p.queued[1:]
	}
	if drain {
		p.outCount += p.outCredit
		p.outCredit = 0
	}
	if echo || drain {
		s.sendLinkFlowLocked(l, p.outCount, p.outCredit, drain)
	}
	return nil
}

func (s *session) sendResponseLocked(l *link, payload []byte) {
	p := l.mgmt
	id := s.nextDeliveryID
	s.nextDeliveryID++
	p.outCount++
	p.outCredit--
	_ = s.transferLocked(l.handle, id, []byte{}, true, payload)
}

func (s *session) mgmtTransfer(l *link, f *frame) *amqpError {
	p := l.mgmt
	if asBool(field(f.Fields, 5)) {
		return newError(condNotImplemented, "multi-transfer management requests are not supported")
	}
	if p.inCredit == 0 {
		return newError(condTransferLimit, "insufficient credit (0) for management link from client to RabbitMQ")
	}
	if p.out == nil {
		return newError(condPreconditionFail, "received transfer on half open management link pair")
	}
	p.inCredit--
	p.inCount++
	resp, err := s.handleRequest(f.Payload)
	if err != nil {
		return err
	}
	if !asBool(field(f.Fields, 4)) {
		id := asUint(field(f.Fields, 1))
		s.sendDisposition(id, id, acceptedState{})
	}
	s.mu.Lock()
	if p.outCredit > 0 && len(p.queued) == 0 {
		s.sendResponseLocked(p.out, resp)
	} else {
		p.queued = append(p.queued, resp)
	}
	s.mu.Unlock()
	if p.inCredit < mgmtLinkCredit/2 {
		p.inCredit = mgmtLinkCredit
		s.sendLinkFlow(l, p.inCount, p.inCredit, false)
	}
	return nil
}

// httpError is a failed management request.
type httpError struct {
	status string
	text   string
}

func httpErr(status, format string, args ...any) *httpError {
	return &httpError{status: status, text: fmt.Sprintf(format, args...)}
}

// handleRequest answers one management request. A request the node does
// not understand ends the session, as RabbitMQ's crashes.
func (s *session) handleRequest(payload []byte) ([]byte, *amqpError) {
	sections, err := splitSections(payload)
	if err != nil {
		return nil, newError(condDecodeError, "malformed management request")
	}
	var props []any
	var body any
	for _, sec := range sections {
		switch sec.code {
		case secProperties:
			props = asList(sec.value)
		case secValue:
			body = sec.value
		}
	}
	to, ok1 := field(props, 2).(string)
	method, ok2 := field(props, 3).(string)
	replyTo, _ := field(props, 4).(string)
	if !ok1 || !ok2 || replyTo != "$me" {
		return nil, newError(condInternalError, "bad management request")
	}
	status, value, herr, fatal := s.dispatch(method, to, body)
	if fatal != nil {
		return nil, fatal
	}
	if herr != nil {
		status, value = herr.status, herr.text
	}
	enc := &encoder{}
	respProps := []any{nil, nil, nil, status, nil, field(props, 0)}
	enc.value(described{Desc: uint64(secProperties), Value: trimList(respProps)})
	enc.value(described{Desc: uint64(secAppProps), Value: orderedMap{{"http:response", "1.1"}}})
	enc.value(described{Desc: uint64(secValue), Value: value})
	return enc.b, nil
}

// dispatch routes a request. fatal ends the session.
func (s *session) dispatch(method, target string, body any) (status string, value any, herr *httpError, fatal *amqpError) {
	path, rawQuery, _ := strings.Cut(target, "?")
	if !strings.HasPrefix(path, "/") {
		return "", nil, nil, newError(condInternalError, "bad management path")
	}
	seg := strings.Split(path[1:], "/")
	unknown := newError(condInternalError, "unsupported management request %s %s", method, target)
	defer func() {
		if r := recover(); r != nil {
			if he, ok := r.(*httpError); ok {
				herr = he
				return
			}
			if ae, ok := r.(*amqpError); ok {
				fatal = ae
				return
			}
			panic(r)
		}
	}()
	switch {
	case method == "GET" && len(seg) == 2 && seg[0] == "queues" && body == nil:
		return s.getQueue(decodeSeg(seg[1]))
	case method == "PUT" && len(seg) == 2 && seg[0] == "queues":
		return s.putQueue(decodeSeg(seg[1]), body)
	case method == "PUT" && len(seg) == 2 && seg[0] == "exchanges":
		return s.putExchange(decodeSeg(seg[1]), body)
	case method == "DELETE" && len(seg) == 3 && seg[0] == "queues" && seg[2] == "messages" && body == nil:
		return s.purgeQueue(decodeSeg(seg[1]))
	case method == "DELETE" && len(seg) == 2 && seg[0] == "queues" && body == nil:
		return s.deleteQueue(decodeSeg(seg[1]))
	case method == "DELETE" && len(seg) == 2 && seg[0] == "exchanges" && body == nil:
		return s.deleteExchange(decodeSeg(seg[1]))
	case method == "POST" && len(seg) == 1 && seg[0] == "bindings":
		return s.postBinding(body)
	case method == "DELETE" && len(seg) == 2 && seg[0] == "bindings" && body == nil:
		return s.deleteBinding(seg[1])
	case method == "GET" && len(seg) == 1 && seg[0] == "bindings" && body == nil:
		q, ok := parseQuery(rawQuery)
		if !ok {
			return "", nil, httpErr("400", "failed to dissect query '%s'", rawQuery), nil
		}
		if _, ok := q.get("src"); !ok {
			return "", nil, nil, unknown
		}
		if _, ok := q.get("key"); !ok {
			return "", nil, nil, unknown
		}
		return s.getBindings(q)
	}
	return "", nil, nil, unknown
}

// decodeSeg percent-decodes a path segment like cow_uri:urldecode.
func decodeSeg(s string) string {
	d, err := url.PathUnescape(s)
	if err != nil {
		panic(httpErr("400", "failed to normalize URI"))
	}
	return d
}

func (s *session) mustAccess(kind, name, perm string) {
	if !s.c.srv.Broker.Auth().Can(s.c.user, s.c.vhost, name, perm) {
		panic(s.accessRefused(perm, kind, name))
	}
}

func prohibitCRLF(name string) {
	if strings.ContainsAny(name, "\r\n") {
		panic(httpErr("400", "Bad name '%s': line feed and carriage return characters not allowed", name))
	}
}

func (s *session) prohibitReserved(kind, name string) {
	if strings.HasPrefix(name, "amq.") {
		panic(httpErr("403", "%s '%s' in vhost '%s' starts with reserved prefix 'amq.'", kind, name, s.c.vhost))
	}
}

func prohibitDefaultExchange(name string) {
	if name == "" {
		panic(httpErr("403", "operation not permitted on the default exchange"))
	}
}

// encodeQueue is a queue's response body.
func (s *session) encodeQueue(q *broker.Queue, messages, consumers int) orderedMap {
	node := s.c.srv.Broker.NodeName()
	qtype := q.Options().QueueType
	if qtype == "" {
		qtype = "classic"
	}
	return orderedMap{
		{"leader", node},
		{"message_count", uint64(messages)},
		{"consumer_count", uint32(consumers)},
		{"name", q.Name},
		{"vhost", s.c.vhost},
		{"durable", q.Durable},
		{"auto_delete", q.AutoDelete},
		{"exclusive", q.Exclusive},
		{"type", qtype},
		{"arguments", argsTo10(q.Args)},
		{"replicas", array{Code: 0xa1, Items: []any{node}}},
	}
}

// argsTo10 converts AMQP 0-9-1 arguments to an AMQP 1.0 map with utf8
// keys, as args_amqpl_to_amqp does.
func argsTo10(t model.Table) orderedMap {
	out := orderedMap{}
	for _, k := range sortedKeys(t) {
		if _, dec := t[k].(model.Decimal); dec {
			continue
		}
		out = append(out, entry{k, from091(t[k])})
	}
	return out
}

// argsFrom10 converts request arguments to AMQP 0-9-1, as
// args_amqp_to_amqpl does.
func argsFrom10(v any) model.Table {
	m, ok := v.(map[string]any)
	if !ok {
		if v == nil {
			return model.Table{}
		}
		panic(httpErr("400", "unsupported argument %s", erlValue(v)))
	}
	out := model.Table{}
	for k, x := range m {
		cv, ok := to091(x)
		if !ok {
			panic(httpErr("400", "unsupported argument name or value {{utf8,%s},%s}", erlBinary(k, 100), erlValue(x)))
		}
		if i, ok := cv.(int64); ok {
			out[k] = i
			continue
		}
		out[k] = cv
	}
	return out
}

func (s *session) getQueue(name string) (string, any, *httpError, *amqpError) {
	s.mustAccessAny("queue", name)
	q, ok := s.c.v.Queue(name)
	if !ok {
		return "", nil, httpErr("404", "queue '%s' in vhost '%s' not found", name, s.c.vhost), nil
	}
	ready, _ := q.Depth()
	return "200", s.encodeQueue(q, ready, len(q.Consumers())), nil, nil
}

// mustAccessAny requires any permission on a resource, as a passive
// declare does.
func (s *session) mustAccessAny(kind, name string) {
	a := s.c.srv.Broker.Auth()
	for _, perm := range []string{"read", "write", "configure"} {
		if a.Can(s.c.user, s.c.vhost, name, perm) {
			return
		}
	}
	panic(s.accessRefused("configure", kind, name))
}

func (s *session) putQueue(name string, body any) (string, any, *httpError, *amqpError) {
	durable, exclusive, autoDelete := true, false, false
	args := model.Table{}
	m, ok := body.(map[string]any)
	if !ok {
		panic(newError(condInternalError, "bad queue declaration"))
	}
	for _, k := range sortedKeys(m) {
		v := m[k]
		b, isBool := v.(bool)
		switch {
		case k == "durable" && isBool:
			durable = b
		case k == "exclusive" && isBool:
			exclusive = b
		case k == "auto_delete" && isBool:
			autoDelete = b
		case k == "arguments":
			args = argsFrom10(v)
		default:
			return "", nil, httpErr("400", "bad queue property {{utf8,%s},%s}", erlBinary(k, 100), erlValue(v)), nil
		}
	}
	if name == "" {
		return "", nil, httpErr("400", "declare queue with empty name not allowed"), nil
	}
	prohibitCRLF(name)
	s.prohibitReserved("queue", name)
	s.mustAccess("queue", name, "configure")
	owner := ""
	if exclusive {
		owner = s.c.owner()
	}
	_, existed := s.c.v.Queue(name)
	q, err := s.c.v.DeclareQueue(name, false, durable, exclusive, autoDelete, args, owner)
	if err != nil {
		if err.Code == broker.CodePreconditionFail {
			return "", nil, httpErr("409", "%s", err.Text), nil
		}
		return "", nil, httpErr("400", "%s", err.Text), nil
	}
	if !existed {
		return "201", s.encodeQueue(q, 0, 0), nil, nil
	}
	ready, _ := q.Depth()
	return "200", s.encodeQueue(q, ready, len(q.Consumers())), nil, nil
}

func (s *session) purgeQueue(name string) (string, any, *httpError, *amqpError) {
	s.mustAccess("queue", name, "read")
	n, err := s.c.v.PurgeQueue(name)
	if err != nil {
		if err.Code == broker.CodeNotFound {
			return "", nil, httpErr("404", "no queue '%s' in vhost '%s'", name, s.c.vhost), nil
		}
		return "", nil, httpErr("400", "%s", err.Text), nil
	}
	return "200", orderedMap{{"message_count", uint64(n)}}, nil, nil
}

func (s *session) deleteQueue(name string) (string, any, *httpError, *amqpError) {
	prohibitCRLF(name)
	s.mustAccess("queue", name, "configure")
	n := 0
	if q, ok := s.c.v.Queue(name); ok {
		if q.Exclusive && q.Owner != s.c.owner() {
			return "", nil, httpErr("400", "cannot obtain exclusive access to locked queue '%s' in vhost '%s'. It could be originally declared on another connection or the exclusive property value does not match that of the original declaration.", name, s.c.vhost), nil
		}
		n, _ = q.Depth()
		if err := s.c.v.DeleteQueue(name, false, false); err != nil && err.Code != broker.CodeNotFound {
			return "", nil, httpErr("400", "%s", err.Text), nil
		}
	}
	return "200", orderedMap{{"message_count", uint64(n)}}, nil, nil
}

var exchangeTypes = map[string]bool{
	"direct": true, "fanout": true, "topic": true, "headers": true, broker.DelayedExchangeType: true,
}

func (s *session) putExchange(name string, body any) (string, any, *httpError, *amqpError) {
	typ, durable, autoDelete, internal := "direct", true, false, false
	args := model.Table{}
	m, ok := body.(map[string]any)
	if !ok {
		panic(newError(condInternalError, "bad exchange declaration"))
	}
	for _, k := range sortedKeys(m) {
		v := m[k]
		b, isBool := v.(bool)
		str, isStr := v.(string)
		switch {
		case k == "durable" && isBool:
			durable = b
		case k == "auto_delete" && isBool:
			autoDelete = b
		case k == "internal" && isBool:
			internal = b
		case k == "type" && isStr:
			typ = str
		case k == "arguments":
			args = argsFrom10(v)
		default:
			return "", nil, httpErr("400", "bad exchange property {{utf8,%s},%s}", erlBinary(k, 100), erlValue(v)), nil
		}
	}
	if !exchangeTypes[typ] {
		return "", nil, httpErr("400", "invalid exchange type '%s'", typ), nil
	}
	prohibitDefaultExchange(name)
	s.mustAccess("exchange", name, "configure")
	if _, ok := s.c.v.Exchange(name); !ok {
		prohibitCRLF(name)
		s.prohibitReserved("exchange", name)
	}
	if _, err := s.c.v.DeclareExchange(name, typ, false, durable, autoDelete, internal, args); err != nil {
		if err.Code == broker.CodePreconditionFail {
			return "", nil, httpErr("409", "%s", err.Text), nil
		}
		return "", nil, httpErr("400", "%s", err.Text), nil
	}
	return "204", nil, nil, nil
}

func (s *session) deleteExchange(name string) (string, any, *httpError, *amqpError) {
	prohibitCRLF(name)
	prohibitDefaultExchange(name)
	s.prohibitReserved("exchange", name)
	s.mustAccess("exchange", name, "configure")
	if err := s.c.v.DeleteExchange(name, false); err != nil && err.Code != broker.CodeNotFound {
		return "", nil, httpErr("400", "%s", err.Text), nil
	}
	return "204", nil, nil, nil
}

// bindingChecks validates a binding's names and permissions.
func (s *session) bindingChecks(src, dstKind, dst string) {
	prohibitDefaultExchange(src)
	prohibitCRLF(src)
	if dstKind == "exchange" {
		prohibitDefaultExchange(dst)
	}
	prohibitCRLF(dst)
	s.mustAccess(dstKind, dst, "write")
	s.mustAccess("exchange", src, "read")
}

func (s *session) postBinding(body any) (string, any, *httpError, *amqpError) {
	m, ok := body.(map[string]any)
	if !ok {
		panic(newError(condInternalError, "bad binding"))
	}
	var src, dst, dstKind, key string
	var haveSrc, haveKey, haveArgs bool
	args := model.Table{}
	for _, k := range sortedKeys(m) {
		v := m[k]
		str, isStr := v.(string)
		switch {
		case k == "source" && isStr:
			src, haveSrc = str, true
		case k == "destination_queue" && isStr:
			dst, dstKind = str, "queue"
		case k == "destination_exchange" && isStr:
			dst, dstKind = str, "exchange"
		case k == "binding_key" && isStr:
			key, haveKey = str, true
		case k == "arguments":
			args, haveArgs = argsFrom10(v), true
		default:
			return "", nil, httpErr("400", "bad binding field {{utf8,%s},%s}", erlBinary(k, 100), erlValue(v)), nil
		}
	}
	if !haveSrc || !haveKey || !haveArgs || dstKind == "" {
		panic(newError(condInternalError, "incomplete binding"))
	}
	s.bindingChecks(src, dstKind, dst)
	v := s.c.v
	if _, ok := v.Exchange(src); !ok {
		return "", nil, httpErr("400", "no exchange '%s' in vhost '%s'", src, s.c.vhost), nil
	}
	var err *broker.Error
	if dstKind == "queue" {
		if _, ok := v.Queue(dst); !ok {
			return "", nil, httpErr("400", "no queue '%s' in vhost '%s'", dst, s.c.vhost), nil
		}
		err = v.BindQueue(dst, src, key, args)
	} else {
		if _, ok := v.Exchange(dst); !ok {
			return "", nil, httpErr("400", "no exchange '%s' in vhost '%s'", dst, s.c.vhost), nil
		}
		err = v.BindExchange(dst, src, key, args)
	}
	if err != nil {
		return "", nil, httpErr("400", "%s", err.Text), nil
	}
	return "204", nil, nil, nil
}

var bindingSegment = regexp.MustCompile(`^src=([0-9A-Za-z\-._~%]+);dst([eq])=([0-9A-Za-z\-._~%]+);key=([0-9A-Za-z\-._~%]*);args=([0-9A-Za-z\-_]*)$`)

func (s *session) deleteBinding(segment string) (string, any, *httpError, *amqpError) {
	m := bindingSegment.FindStringSubmatch(segment)
	if m == nil {
		shown := segment
		if len(shown) > 200 {
			shown = shown[:200] + "..."
		}
		return "", nil, httpErr("400", "bad binding path segment '%s'", shown), nil
	}
	src, dst, key := decodeSeg(m[1]), decodeSeg(m[3]), decodeSeg(m[4])
	dstKind := "queue"
	if m[2] == "e" {
		dstKind = "exchange"
	}
	s.bindingChecks(src, dstKind, dst)
	for _, b := range s.bindingsBetween(src, dstKind, dst) {
		if b.RoutingKey == key && argsHash(b.Args) == m[5] {
			if dstKind == "queue" {
				_ = s.c.v.UnbindQueue(dst, src, key, b.Args)
			} else {
				_ = s.c.v.UnbindExchange(dst, src, key, b.Args)
			}
			break
		}
	}
	return "204", nil, nil, nil
}

func (s *session) bindingsBetween(src, dstKind, dst string) []broker.BindingInfo {
	ex, ok := s.c.v.Exchange(src)
	if !ok {
		return nil
	}
	var out []broker.BindingInfo
	for _, b := range ex.Bindings() {
		if b.DestinationType == dstKind && b.Destination == dst {
			out = append(out, b)
		}
	}
	return out
}

func (s *session) getBindings(q query) (string, any, *httpError, *amqpError) {
	src, _ := q.get("src")
	key, _ := q.get("key")
	dstKind, dst := "", ""
	if x, ok := q.get("dste"); ok {
		dstKind, dst = "exchange", x
	} else if x, ok := q.get("dstq"); ok {
		dstKind, dst = "queue", x
	} else {
		return "", nil, httpErr("400", "missing 'dste' or 'dstq' in query: %s", q.erlang(len("missing 'dste' or 'dstq' in query: "))), nil
	}
	s.bindingChecks(src, dstKind, dst)
	out := []any{}
	for _, b := range s.bindingsBetween(src, dstKind, dst) {
		if b.RoutingKey != key {
			continue
		}
		char := "q"
		if dstKind == "exchange" {
			char = "e"
		}
		location := "/bindings/src=" + quoteURI(src) + ";dst" + char + "=" + quoteURI(dst) +
			";key=" + quoteURI(b.RoutingKey) + ";args=" + argsHash(b.Args)
		out = append(out, orderedMap{
			{"source", src},
			{"destination_" + dstKind, dst},
			{"binding_key", b.RoutingKey},
			{"arguments", argsTo10(b.Args)},
			{"location", location},
		})
	}
	return "200", out, nil, nil
}

// argsHash identifies binding arguments in a binding location: empty for
// no arguments, otherwise a 32-bit hash in unpadded base64url, the shape
// RabbitMQ uses (its hash is erlang:phash2, so the values differ).
func argsHash(t model.Table) string {
	if len(t) == 0 {
		return ""
	}
	h := fnv.New32a()
	for _, k := range sortedKeys(t) {
		fmt.Fprintf(h, "%s\x00%T\x00%v\x00", k, t[k], t[k])
	}
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], h.Sum32())
	return base64.RawURLEncoding.EncodeToString(b[:])
}

// query is a decoded query string; later keys win, as in a map.
type query map[string]string

func (q query) get(k string) (string, bool) { v, ok := q[k]; return v, ok }

func parseQuery(raw string) (query, bool) {
	q := query{}
	if raw == "" {
		return q, true
	}
	for _, part := range strings.Split(raw, "&") {
		k, v, _ := strings.Cut(part, "=")
		dk, err1 := url.QueryUnescape(k)
		dv, err2 := url.QueryUnescape(v)
		if err1 != nil || err2 != nil {
			return nil, false
		}
		q[dk] = dv
	}
	return q, true
}

// erlang formats the query as an Erlang map of binaries printed at column
// col: on one line when it fits in 80 columns, otherwise one entry a line.
func (q query) erlang(col int) string {
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = erlBinary(k, 100) + " => " + erlBinary(q[k], 100)
	}
	one := "#{" + strings.Join(parts, ",") + "}"
	if col+len(one) <= 80 {
		return one
	}
	return "#{" + strings.Join(parts, ",\n"+strings.Repeat(" ", col+2)) + "}"
}

// erlValue formats a decoded AMQP 1.0 value as RabbitMQ prints it.
func erlValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return fmt.Sprint(x)
	case string:
		return "{utf8," + erlBinary(x, 100) + "}"
	case symbol:
		return "{symbol," + erlBinary(string(x), 100) + "}"
	case []byte:
		return "{binary," + erlBinary(string(x), 100) + "}"
	case int8:
		return fmt.Sprintf("{byte,%d}", x)
	case uint8:
		return fmt.Sprintf("{ubyte,%d}", x)
	case int16:
		return fmt.Sprintf("{short,%d}", x)
	case uint16:
		return fmt.Sprintf("{ushort,%d}", x)
	case int32:
		return fmt.Sprintf("{int,%d}", x)
	case uint32:
		return fmt.Sprintf("{uint,%d}", x)
	case int64:
		return fmt.Sprintf("{long,%d}", x)
	case uint64:
		return fmt.Sprintf("{ulong,%d}", x)
	case float32:
		return fmt.Sprintf("{float,%v}", x)
	case float64:
		return fmt.Sprintf("{double,%v}", x)
	case timestamp:
		return fmt.Sprintf("{timestamp,%d}", int64(x))
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = erlValue(e)
		}
		return "{list,[" + strings.Join(parts, ",") + "]}"
	case map[string]any:
		parts := make([]string, 0, len(x))
		for _, k := range sortedKeys(x) {
			parts = append(parts, "{{utf8,"+erlBinary(k, 100)+"},"+erlValue(x[k])+"}")
		}
		return "{map,[" + strings.Join(parts, ",") + "]}"
	}
	return fmt.Sprint(v)
}
