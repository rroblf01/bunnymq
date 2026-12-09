package mqtt

import (
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Messages follow RabbitMQ 4's mc_mqtt: an MQTT message keeps the MQTT 5
// properties forwarded to MQTT subscribers (model.MQTT) and gets an AMQP 0-9-1
// view for other protocols; messages from other protocols are converted to
// MQTT from their AMQP 0-9-1 view.

// amqpTopic converts an MQTT topic or topic filter to an AMQP routing or
// binding key, as rabbit_mqtt_util:mqtt_to_amqp does: "/" becomes "." and
// "+" becomes "*". Dots are kept, so "a.b/c" and "a/b.c" both become "a.b.c".
func amqpTopic(s string) string {
	return translate(s, '/', '.', '+', '*')
}

// mqttTopic converts an AMQP routing key to an MQTT topic, as
// rabbit_mqtt_util:amqp_to_mqtt does: "." becomes "/" and "*" becomes "+".
func mqttTopic(s string) string {
	return translate(s, '.', '/', '*', '+')
}

func translate(s string, from1, to1, from2, to2 byte) string {
	if strings.IndexByte(s, from1) < 0 && strings.IndexByte(s, from2) < 0 {
		return s
	}
	b := []byte(s)
	for i, c := range b {
		switch c {
		case from1:
			b[i] = to1
		case from2:
			b[i] = to2
		}
	}
	return string(b)
}

func validUTF8String(s string) bool {
	return len(s) <= 65535 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func validShortStr(b []byte) bool {
	return len(b) <= 255 && utf8.Valid(b)
}

// newMessage builds the message of an MQTT PUBLISH (or will) with its MQTT 5
// properties.
func newMessage(topic string, body []byte, qos byte, props properties, now time.Time) *model.Message {
	q := &model.MQTT{Expiry: -1}
	w := &writer{}
	if v, ok := props[propPayloadFormat].(uint8); ok {
		w.u8(propPayloadFormat)
		w.u8(v)
	}
	ct, hasCT := props[propContentType].(string)
	if hasCT {
		w.u8(propContentType)
		w.utf8(ct)
	}
	rt, hasRT := props[propResponseTopic].(string)
	if hasRT {
		w.u8(propResponseTopic)
		w.utf8(rt)
	}
	corr, hasCorr := props[propCorrelationData].([]byte)
	if hasCorr {
		w.u8(propCorrelationData)
		w.binaryData(corr)
	}
	ups, _ := props[propUserProperty].([][2]string)
	for _, kv := range ups {
		w.u8(propUserProperty)
		w.utf8(kv[0])
		w.utf8(kv[1])
	}
	if exp, ok := props[propMessageExpiry].(uint32); ok {
		q.Expiry = int64(exp)
		q.Published = now.UnixMilli()
	}
	q.Props = w.b

	// The AMQP 0-9-1 view (mc_mqtt:convert_to(mc_amqpl, ...)).
	p := model.Properties{DeliveryMode: 1}
	if qos > 0 {
		p.DeliveryMode = 2
	}
	if hasCT && len(ct) <= 255 && isASCII(ct) {
		p.ContentType = ct
	}
	headers := model.Table{}
	for _, kv := range ups {
		if len(kv[0]) > 255 {
			continue
		}
		if _, dup := headers[kv[0]]; !dup { // the first value wins
			headers[kv[0]] = kv[1]
		}
	}
	if hasRT {
		headers["x-reply-to-topic"] = amqpTopic(rt)
	}
	if hasCorr {
		if validShortStr(corr) {
			p.CorrelationID = string(corr)
		} else {
			headers["x-correlation-id"] = string(corr)
		}
	}
	if q.Expiry >= 0 {
		p.Expiration = strconv.FormatInt(q.Expiry*1000, 10)
		p.Timestamp = now.Unix()
	}
	if len(headers) > 0 {
		p.Headers = headers
	}
	return &model.Message{
		Exchange: "amq.topic", RoutingKey: amqpTopic(topic),
		Properties: p, Body: body, MQTT: q,
	}
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// messageQoS is the QoS a message travels with: 1 when it is durable.
func messageQoS(msg *model.Message) byte {
	if msg.Persistent() {
		return 1
	}
	return 0
}

// deliveryProperties encodes the MQTT 5 property block (without its length)
// of a message delivered to a subscriber.
func deliveryProperties(msg *model.Message, now time.Time) []byte {
	if q := msg.MQTT; q != nil {
		if q.Expiry < 0 {
			return q.Props
		}
		remaining := q.Expiry*1000 - (now.UnixMilli() - q.Published)
		if remaining < 0 {
			remaining = 0
		}
		w := &writer{b: append([]byte(nil), q.Props...)}
		w.u8(propMessageExpiry)
		w.u32(uint32(remaining / 1000))
		return w.b
	}
	// mc_mqtt:convert_from(mc_amqpl, ...): message expiry is not forwarded.
	p := msg.Properties
	w := &writer{}
	if p.ContentType != "" && validUTF8String(p.ContentType) {
		w.u8(propContentType)
		w.utf8(p.ContentType)
	}
	h := p.Headers
	skip := map[string]bool{}
	if rt, ok := h["x-reply-to-topic"].(string); ok {
		skip["x-reply-to-topic"] = true
		if t := mqttTopic(rt); validUTF8String(t) {
			w.u8(propResponseTopic)
			w.utf8(t)
		}
	}
	if p.CorrelationID != "" {
		w.u8(propCorrelationData)
		w.binaryData([]byte(p.CorrelationID))
	} else if corr, ok := h["x-correlation-id"].(string); ok {
		skip["x-correlation-id"] = true
		if len(corr) <= 65535 {
			w.u8(propCorrelationData)
			w.binaryData([]byte(corr))
		}
	}
	keys := make([]string, 0, len(h))
	for k := range h {
		if !skip[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		v, ok := userPropertyValue(h[k])
		if !ok || !validUTF8String(k) || !validUTF8String(v) {
			continue
		}
		w.u8(propUserProperty)
		w.utf8(k)
		w.utf8(v)
	}
	return w.b
}

// userPropertyValue converts an AMQP 0-9-1 header value to a user property
// value, as amqpl_field_to_utf8_string_pair does.
func userPropertyValue(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, utf8.ValidString(x) && !strings.ContainsRune(x, 0)
	case int8:
		return strconv.FormatInt(int64(x), 10), true
	case uint8:
		return strconv.FormatUint(uint64(x), 10), true
	case int16:
		return strconv.FormatInt(int64(x), 10), true
	case uint16:
		return strconv.FormatUint(uint64(x), 10), true
	case int32:
		return strconv.FormatInt(int64(x), 10), true
	case uint32:
		return strconv.FormatUint(uint64(x), 10), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case int:
		return strconv.Itoa(x), true
	case time.Time:
		return strconv.FormatInt(x.Unix(), 10), true
	case float32:
		return erlFloat(float64(x)), true
	case float64:
		return erlFloat(x), true
	case bool:
		return strconv.FormatBool(x), true
	case nil:
		return "", true
	}
	return "", false
}

// erlFloat formats a float like Erlang's float_to_binary/1 (scientific
// notation with 20 decimals).
func erlFloat(f float64) string {
	return strconv.FormatFloat(f, 'e', 20, 64)
}

// writeProperties writes a property block with its length.
func writeProperties(w *writer, level byte, props []byte) {
	if level < 5 {
		return
	}
	w.varint(uint32(len(props)))
	w.raw(props)
}
