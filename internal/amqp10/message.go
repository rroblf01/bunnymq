package amqp10

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Messages follow RabbitMQ 4's message containers: an AMQP 1.0 message is
// kept as published (model.AMQP10) and AMQP 1.0 consumers get it back with a
// fresh header and message annotations; its AMQP 0-9-1 view (Properties and
// Body) follows mc_amqpl, and messages published over AMQP 0-9-1, MQTT or
// STOMP are converted to AMQP 1.0 by the same rules.

// Section descriptors.
const (
	secHeader      = 0x70
	secDeliveryAnn = 0x71
	secMessageAnn  = 0x72
	secProperties  = 0x73
	secAppProps    = 0x74
	secData        = 0x75
	secSequence    = 0x76
	secValue       = 0x77
	secFooter      = 0x78
)

var sectionNames = map[string]uint64{
	"amqp:header:list": secHeader, "amqp:delivery-annotations:map": secDeliveryAnn,
	"amqp:message-annotations:map": secMessageAnn, "amqp:properties:list": secProperties,
	"amqp:application-properties:map": secAppProps, "amqp:data:binary": secData,
	"amqp:amqp-sequence:list": secSequence, "amqp:amqp-value:*": secValue, "amqp:footer:map": secFooter,
}

func descriptorCode(v any) uint64 {
	switch x := v.(type) {
	case symbol:
		return sectionNames[string(x)]
	case string:
		return sectionNames[x]
	}
	return asUlong(v)
}

// amqp10Type is the AMQP 0-9-1 type of a message whose body is not data
// sections: the body holds the encoded AMQP 1.0 sections.
const amqp10Type = "amqp-1.0"

// parsedSection is one section of a message.
type parsedSection struct {
	code       uint64
	start, end int // the whole section
	valStart   int // the value, after the descriptor
	value      any
}

var errBadMessage = errors.New("amqp10: malformed message")

func splitSections(payload []byte) ([]parsedSection, error) {
	d := newDecoder(payload)
	var out []parsedSection
	for d.pos < len(payload) {
		start := d.pos
		if d.u8() != 0x00 {
			return nil, errBadMessage
		}
		desc := d.value()
		valStart := d.pos
		v := d.value()
		if d.err != nil {
			return nil, errBadMessage
		}
		out = append(out, parsedSection{code: descriptorCode(desc), start: start, end: d.pos, valStart: valStart, value: v})
	}
	return out, nil
}

// msgAddress is the routing information of a published message.
type msgAddress struct {
	to      string
	hasTo   bool
	subject string
}

// parseMessage builds a message from an AMQP 1.0 transfer payload.
func parseMessage(payload []byte) (*model.Message, msgAddress, error) {
	var addr msgAddress
	sections, err := splitSections(payload)
	if err != nil {
		return nil, addr, err
	}
	a := &model.AMQP10{Priority: -1, TTL: -1}
	msg := &model.Message{AMQP10: a}
	bareStart := len(payload)
	var header, props []any
	var appProps map[string]any
	var annotations []rawEntry
	var bodies []parsedSection
	for _, s := range sections {
		switch s.code {
		case secHeader:
			header = asList(s.value)
			a.HasHeader = true
		case secDeliveryAnn:
		case secMessageAnn:
			a.Annotations = payload[s.valStart:s.end]
			annotations, _ = rawMap(a.Annotations)
		default:
			if s.start < bareStart {
				bareStart = s.start
			}
			switch s.code {
			case secProperties:
				props = asList(s.value)
			case secAppProps:
				appProps = asMap(s.value)
			case secData, secSequence, secValue:
				bodies = append(bodies, s)
			}
		}
	}
	if len(bodies) == 0 {
		return nil, addr, errBadMessage
	}
	a.Bare = append([]byte(nil), payload[bareStart:]...)
	if a.Annotations != nil {
		a.Annotations = append([]byte(nil), a.Annotations...)
	}
	ma := map[string]any{}
	for _, e := range annotations {
		ma[e.Key] = e.Value
	}

	p := &msg.Properties
	if header != nil {
		if d, ok := field(header, 0).(bool); ok {
			a.Durable = d
			p.DeliveryMode = 1
			if d {
				p.DeliveryMode = 2
			}
		}
		if pr, ok := field(header, 1).(uint8); ok {
			a.Priority = int16(pr)
			p.Priority = pr
		}
		if ttl, ok := field(header, 2).(uint32); ok {
			a.TTL = int64(ttl)
			p.Expiration = strconv.FormatUint(uint64(ttl), 10)
		}
	}
	if p.DeliveryMode == 0 {
		if v, ok := ma["x-basic-delivery-mode"].(uint8); ok {
			p.DeliveryMode = v
		}
	}
	if a.Priority < 0 {
		if v, ok := ma["x-basic-priority"].(uint8); ok {
			p.Priority = v
		}
	}
	if p.Expiration == "" {
		p.Expiration = shortString(ma["x-basic-expiration"])
	}

	// The AMQP 0-9-1 body: data sections concatenated, anything else kept
	// encoded (with the footer) and typed amqp-1.0.
	if bodies[0].code == secData {
		if len(bodies) == 1 {
			b, _ := bodies[0].value.([]byte)
			off := len(a.Bare) - (len(payload) - bodies[0].end) - len(b)
			msg.Body = a.Bare[off : off+len(b) : off+len(b)]
			a.BodyInBare, a.BodyOffset = true, off
		} else {
			for _, s := range bodies {
				b, _ := s.value.([]byte)
				msg.Body = append(msg.Body, b...)
			}
		}
		p.Type = shortString(ma["x-basic-type"])
	} else {
		msg.Body = append([]byte(nil), payload[bodies[0].start:]...)
		p.Type = amqp10Type
	}

	headers := model.Table{}
	for k, v := range appProps {
		if len(k) > 255 {
			continue
		}
		if cv, ok := to091(v); ok {
			headers[k] = cv
		}
	}
	for _, e := range annotations {
		k := e.Key
		switch {
		case k == "x-cc":
			if cv, ok := to091(e.Value); ok {
				headers["CC"] = cv
			}
		case k == "x-opt-rabbitmq-received-time":
			if ts, ok := e.Value.(timestamp); ok {
				headers["timestamp_in_ms"] = int64(ts)
			}
		case k == "x-opt-deaths":
			if deaths := deathsFrom10(e.Value); deaths != nil {
				headers["x-death"] = deaths
			}
		case k == "x-stream-filter-value":
			a.StreamFilter, _ = e.Value.(string)
			if cv, ok := to091(e.Value); ok {
				headers[k] = cv
			}
		case strings.HasPrefix(k, "x-") && len(k) <= 255 && !internalHeader(k):
			if cv, ok := to091(e.Value); ok {
				headers[k] = cv
			}
		}
	}
	if props != nil {
		if to, ok := field(props, 2).(string); ok {
			addr.to, addr.hasTo = to, true
		}
		addr.subject, _ = field(props, 3).(string)
		p.MessageID = messageID091(field(props, 0), "x-message-id", headers)
		if uid, ok := field(props, 1).([]byte); ok && len(uid) <= 255 {
			p.UserID = string(uid)
		}
		replyTo := shortString(field(props, 4))
		if q, ok := strings.CutPrefix(replyTo, "/queues/"); ok {
			if dq, err := url.PathUnescape(q); err == nil {
				replyTo = dq
			} else {
				replyTo = ""
			}
		}
		p.ReplyTo = replyTo
		p.CorrelationID = messageID091(field(props, 5), "x-correlation-id", headers)
		p.ContentType = shortString(field(props, 6))
		p.ContentEncoding = shortString(field(props, 7))
		if ts, ok := field(props, 9).(timestamp); ok {
			p.Timestamp = int64(ts) / 1000
		}
		p.AppID = shortString(field(props, 10))
	}
	if len(headers) > 0 {
		p.Headers = headers
	}
	return msg, addr, nil
}

// internalHeader reports message annotations that are not AMQP 0-9-1
// headers.
func internalHeader(k string) bool {
	return strings.HasPrefix(k, "x-basic-") || k == "x-routing-key" || k == "x-exchange" || k == "x-death"
}

func shortString(v any) string {
	switch x := v.(type) {
	case string:
		if len(x) <= 255 {
			return x
		}
	case symbol:
		if len(x) <= 255 {
			return string(x)
		}
	}
	return ""
}

// messageID091 converts a message or correlation id: uuids become urn
// strings, ulongs decimal strings, and binaries and long strings go to the
// hdr header.
func messageID091(v any, hdr string, headers model.Table) string {
	switch x := v.(type) {
	case uuid:
		return uuidURN(x)
	case uint64:
		return strconv.FormatUint(x, 10)
	case []byte:
		headers[hdr] = string(x)
	case string:
		if len(x) <= 255 {
			return x
		}
		headers[hdr] = x
	}
	return ""
}

func uuidURN(u uuid) string {
	h := hex.EncodeToString(u[:])
	return "urn:uuid:" + h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

func urnUUID(s string) (uuid, bool) {
	var u uuid
	rest, ok := strings.CutPrefix(s, "urn:uuid:")
	if !ok || len(rest) != 36 {
		return u, false
	}
	b, err := hex.DecodeString(strings.ReplaceAll(rest, "-", ""))
	if err != nil || len(b) != 16 || rest[8] != '-' || rest[13] != '-' || rest[18] != '-' || rest[23] != '-' {
		return u, false
	}
	copy(u[:], b)
	return u, true
}

// to091 converts an AMQP 1.0 value to an AMQP 0-9-1 field value; ok is false
// for values with no equivalent (char, uuid, decimal, described).
func to091(v any) (any, bool) {
	switch x := v.(type) {
	case nil, bool, int8, uint8, int16, uint16, int32, uint32, int64, float32, float64:
		return x, true
	case string:
		return x, true
	case symbol:
		return string(x), true
	case uint64:
		return int64(x), true
	case timestamp:
		return time.UnixMilli(int64(x)).UTC().Truncate(time.Second), true
	case []byte:
		return string(x), true // a longstr, as RabbitMQ converts binaries
	case []any:
		out := make([]any, 0, len(x))
		for _, e := range x {
			if cv, ok := to091(e); ok {
				out = append(out, cv)
			}
		}
		return out, true
	case array:
		return to091(x.Items)
	case map[string]any:
		out := model.Table{}
		for k, e := range x {
			if len(k) > 255 {
				continue
			}
			if cv, ok := to091(e); ok {
				out[k] = cv
			}
		}
		return out, true
	}
	return nil, false
}

// from091 converts an AMQP 0-9-1 field value to AMQP 1.0, as RabbitMQ does.
func from091(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		if utf8.ValidString(x) && !strings.ContainsRune(x, 0) {
			return x
		}
		return []byte(x)
	case []byte:
		return x
	case time.Time:
		return timestamp(x.UnixMilli())
	case int:
		return int64(x)
	case uint64:
		return int64(x)
	case []any:
		out := make([]any, 0, len(x))
		for _, e := range x {
			if _, dec := e.(model.Decimal); dec {
				continue
			}
			out = append(out, from091(e))
		}
		return out
	case model.Table:
		return tableFrom091(x)
	case map[string]any:
		return tableFrom091(x)
	}
	return v
}

func tableFrom091(t map[string]any) orderedMap {
	out := make(orderedMap, 0, len(t))
	for _, k := range sortedKeys(t) {
		if _, dec := t[k].(model.Decimal); dec {
			continue
		}
		out = append(out, entry{symbol(k), from091(t[k])})
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// encodeDelivery encodes the transfer payload of a delivery to an AMQP 1.0
// consumer.
func encodeDelivery(e model.Entry) []byte {
	msg := e.Message
	h := msg.Properties.Headers
	_, deaths := h["x-death"]
	firstAcquirer := !e.Redelivered && msg.DeliveryCount == 0 && !deaths

	enc := &encoder{}
	var header []any
	var annotations orderedMap
	if a := msg.AMQP10; a != nil {
		header = []any{a.Durable, nil, nil, firstAcquirer, msg.DeliveryCount}
		if a.Priority >= 0 {
			header[1] = uint8(a.Priority)
		}
		if a.TTL >= 0 {
			header[2] = uint32(a.TTL)
		}
		if a.Annotations != nil {
			kept, _ := rawMap(a.Annotations)
			for _, ent := range kept {
				if overwrittenAnnotation(ent.Key, h, deaths) {
					continue
				}
				annotations = append(annotations, entry{raw(nil), raw(ent.Raw)})
			}
		}
	} else {
		header = []any{msg.Persistent(), nil, nil, firstAcquirer, msg.DeliveryCount}
		if msg.Properties.Priority != 0 {
			header[1] = msg.Properties.Priority
		}
		if ttl, ok := msg.TTL(); ok {
			header[2] = uint32(ttl / time.Millisecond)
		}
		for _, k := range sortedKeys(h) {
			if _, dec := h[k].(model.Decimal); dec || !strings.HasPrefix(k, "x-") || brokerAnnotation(k) {
				continue
			}
			annotations = append(annotations, entry{symbol(k), from091(h[k])})
		}
		if cc, ok := h["CC"].([]any); ok {
			annotations = append(annotations, entry{symbol("x-cc"), from091(cc)})
		}
		if msg.Properties.Type != "" && msg.Properties.Type != amqp10Type {
			annotations = append(annotations, entry{symbol("x-basic-type"), msg.Properties.Type})
		}
	}
	// Broker annotations: routing, dead-lettering and quorum queue counts.
	for _, k := range []string{"x-first-death-reason", "x-first-death-queue", "x-first-death-exchange",
		"x-last-death-reason", "x-last-death-queue", "x-last-death-exchange", "x-acquired-count", "x-delivery-count",
		"x-stream-offset"} {
		if v, ok := h[k]; ok && (msg.AMQP10 != nil || strings.HasPrefix(k, "x-acquired") || strings.HasPrefix(k, "x-delivery") || k == "x-stream-offset") {
			annotations = append(annotations, entry{symbol(k), from091(v)})
		}
	}
	if deaths {
		if d := deathsTo10(h["x-death"]); d != nil {
			annotations = append(annotations, entry{symbol("x-opt-deaths"), *d})
		}
	}
	annotations = append(annotations,
		entry{symbol("x-exchange"), msg.Exchange},
		entry{symbol("x-routing-key"), msg.RoutingKey})

	if n, ok := h["x-delivery-count"].(int64); ok && n > 0 {
		header[4] = msg.DeliveryCount + uint32(n)
	}
	enc.value(described{Desc: uint64(secHeader), Value: trimList(header)})
	enc.raw(0x00)
	enc.value(uint64(secMessageAnn))
	encodeAnnotations(enc, annotations)
	if a := msg.AMQP10; a != nil {
		enc.b = append(enc.b, a.Bare...)
		return enc.b
	}
	encodeBare091(enc, msg)
	return enc.b
}

// encodeAnnotations encodes a map whose entries may be raw encoded pairs.
func encodeAnnotations(enc *encoder, m orderedMap) {
	start := len(enc.b)
	enc.raw(0xd1)
	enc.b = append(enc.b, 0, 0, 0, 0)
	enc.b = append(enc.b, 0, 0, 0, 0)
	for _, kv := range m {
		if r, ok := kv.Value.(raw); ok {
			if k, ok := kv.Key.(raw); ok && k == nil {
				enc.b = append(enc.b, r...)
				continue
			}
		}
		enc.value(kv.Key)
		enc.value(kv.Value)
	}
	binary.BigEndian.PutUint32(enc.b[start+1:], uint32(len(enc.b)-start-5))
	binary.BigEndian.PutUint32(enc.b[start+5:], uint32(2*len(m)))
}

// overwrittenAnnotation reports publisher annotations the broker replaces.
func overwrittenAnnotation(k string, h model.Table, deaths bool) bool {
	switch k {
	case "x-exchange", "x-routing-key":
		return true
	case "x-opt-deaths":
		return deaths
	}
	if strings.HasPrefix(k, "x-") {
		_, ok := h[k]
		return ok && brokerAnnotation(k)
	}
	return false
}

// brokerAnnotation reports headers the broker adds that travel to AMQP 1.0
// consumers as annotations of their own.
func brokerAnnotation(k string) bool {
	switch k {
	case "x-death", "x-first-death-reason", "x-first-death-queue", "x-first-death-exchange",
		"x-last-death-reason", "x-last-death-queue", "x-last-death-exchange",
		"x-acquired-count", "x-delivery-count", "x-stream-offset":
		return true
	}
	return false
}

// encodeBare091 encodes the bare message of a message published over AMQP
// 0-9-1 (or MQTT, STOMP), as RabbitMQ converts it.
func encodeBare091(enc *encoder, msg *model.Message) {
	p := msg.Properties
	props := make([]any, 11)
	if u, ok := urnUUID(p.MessageID); ok {
		props[0] = u
	} else if p.MessageID != "" {
		props[0] = p.MessageID
	}
	if p.UserID != "" {
		props[1] = []byte(p.UserID)
	}
	if p.ReplyTo != "" {
		props[4] = "/queues/" + quoteURI(p.ReplyTo)
	}
	if u, ok := urnUUID(p.CorrelationID); ok {
		props[5] = u
	} else if p.CorrelationID != "" {
		props[5] = p.CorrelationID
	}
	if p.ContentType != "" {
		props[6] = symbol(p.ContentType)
	}
	if p.ContentEncoding != "" {
		props[7] = symbol(p.ContentEncoding)
	}
	if p.Timestamp != 0 {
		props[9] = timestamp(p.Timestamp * 1000)
	}
	if p.AppID != "" {
		props[10] = p.AppID
	}
	// RabbitMQ leaves out a properties section without properties.
	if l := trimList(props); len(l) > 0 {
		enc.value(described{Desc: uint64(secProperties), Value: l})
	}
	var app orderedMap
	for _, k := range sortedKeys(p.Headers) {
		v := p.Headers[k]
		if strings.HasPrefix(k, "x-") {
			continue
		}
		switch v.(type) {
		case model.Decimal, []any, model.Table, map[string]any:
			continue
		}
		app = append(app, entry{k, from091(v)})
	}
	if len(app) > 0 {
		enc.value(described{Desc: uint64(secAppProps), Value: app})
	}
	if p.Type == amqp10Type {
		enc.b = append(enc.b, msg.Body...)
		return
	}
	enc.value(described{Desc: uint64(secData), Value: msg.Body})
}

// trimList drops trailing nulls, which a list may omit.
func trimList(l []any) []any {
	n := len(l)
	for n > 0 && l[n-1] == nil {
		n--
	}
	return l[:n]
}

// deathsTo10 converts an x-death header to the x-opt-deaths annotation.
func deathsTo10(v any) *array {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := array{Code: 0xc1}
	for _, d := range list {
		t, ok := d.(model.Table)
		if !ok {
			if m, ok := d.(map[string]any); ok {
				t = model.Table(m)
			} else {
				continue
			}
		}
		var at timestamp
		if ts, ok := t["time"].(time.Time); ok {
			at = timestamp(ts.UnixMilli())
		}
		var keys []any
		if rks, ok := t["routing-keys"].([]any); ok {
			for _, k := range rks {
				if s, ok := k.(string); ok {
					keys = append(keys, s)
				}
			}
		}
		m := orderedMap{}
		if exp, ok := t["original-expiration"].(string); ok {
			if n, err := strconv.ParseUint(exp, 10, 32); err == nil {
				m = append(m, entry{symbol("ttl"), uint32(n)})
			}
		}
		count := uint64(0)
		switch c := t["count"].(type) {
		case int64:
			count = uint64(c)
		case int32:
			count = uint64(c)
		}
		qn, _ := t["queue"].(string)
		reason, _ := t["reason"].(string)
		ex, _ := t["exchange"].(string)
		m = append(m,
			entry{symbol("queue"), qn},
			entry{symbol("reason"), symbol(reason)},
			entry{symbol("count"), count},
			entry{symbol("first-time"), at},
			entry{symbol("last-time"), at},
			entry{symbol("exchange"), ex},
			entry{symbol("routing-keys"), array{Code: 0xa1, Items: keys}})
		out.Items = append(out.Items, m)
	}
	return &out
}

// deathsFrom10 converts the x-opt-deaths annotation to an x-death header,
// skipping malformed entries as RabbitMQ does.
func deathsFrom10(v any) []any {
	a, ok := v.(array)
	if !ok {
		return nil
	}
	var out []any
	for _, item := range a.Items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		qn, ok1 := m["queue"].(string)
		reason, ok2 := m["reason"].(symbol)
		count, ok3 := m["count"].(uint64)
		first, ok4 := m["first-time"].(timestamp)
		ex, ok5 := m["exchange"].(string)
		rks, ok6 := m["routing-keys"].(array)
		if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 {
			continue
		}
		keys := []any{}
		for _, k := range rks.Items {
			if s, ok := k.(string); ok {
				keys = append(keys, s)
			}
		}
		t := model.Table{
			"count": int64(count), "reason": string(reason), "queue": qn,
			"time": time.UnixMilli(int64(first)).UTC().Truncate(time.Second), "exchange": ex, "routing-keys": keys,
		}
		if ttl, ok := m["ttl"].(uint32); ok {
			t["original-expiration"] = strconv.FormatUint(uint64(ttl), 10)
		}
		out = append(out, t)
	}
	return out
}

// quoteURI percent-encodes s like Erlang's uri_string:quote/1: unreserved
// characters stay as they are.
func quoteURI(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte("0123456789ABCDEF"[c>>4])
		b.WriteByte("0123456789ABCDEF"[c&15])
	}
	return b.String()
}
