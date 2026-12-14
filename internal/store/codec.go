package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Message payloads use a compact binary encoding that keeps the Go type of
// every header value, so a message reads back exactly as it was published
// (an int32 header stays an int32 and is re-encoded with the same AMQP field
// type after a restart). Lengths are uvarints.
//
//	'N' id:u64 enqueued:i64 expires:i64 redelivered:u8
//	exchange:str routingKey:str properties body:bytes
//
// properties is a u16 bitmask of the fields present followed by those fields.
// Releases up to 1.x wrote 'M' payloads with JSON metadata; they are still
// read.

const (
	propContentType = 1 << iota
	propContentEncoding
	propHeaders
	propDeliveryMode
	propPriority
	propCorrelationID
	propReplyTo
	propExpiration
	propMessageID
	propTimestamp
	propType
	propUserID
	propAppID
	propClusterID
)

var errCorrupt = errors.New("store: corrupt record")

func appendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendBytes(b []byte, p []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(p)))
	return append(b, p...)
}

func appendProperties(b []byte, p *model.Properties) []byte {
	var mask uint16
	strs := []struct {
		bit uint16
		v   string
	}{
		{propContentType, p.ContentType}, {propContentEncoding, p.ContentEncoding},
		{propCorrelationID, p.CorrelationID}, {propReplyTo, p.ReplyTo},
		{propExpiration, p.Expiration}, {propMessageID, p.MessageID},
		{propType, p.Type}, {propUserID, p.UserID}, {propAppID, p.AppID}, {propClusterID, p.ClusterID},
	}
	for _, s := range strs {
		if s.v != "" {
			mask |= s.bit
		}
	}
	if p.Headers != nil {
		mask |= propHeaders
	}
	if p.DeliveryMode != 0 {
		mask |= propDeliveryMode
	}
	if p.Priority != 0 {
		mask |= propPriority
	}
	if p.Timestamp != 0 {
		mask |= propTimestamp
	}
	b = binary.BigEndian.AppendUint16(b, mask)
	if mask&propContentType != 0 {
		b = appendStr(b, p.ContentType)
	}
	if mask&propContentEncoding != 0 {
		b = appendStr(b, p.ContentEncoding)
	}
	if mask&propHeaders != 0 {
		b = appendTable(b, p.Headers)
	}
	if mask&propDeliveryMode != 0 {
		b = append(b, p.DeliveryMode)
	}
	if mask&propPriority != 0 {
		b = append(b, p.Priority)
	}
	for _, s := range strs[2:6] { // correlation id, reply to, expiration, message id
		if mask&s.bit != 0 {
			b = appendStr(b, s.v)
		}
	}
	if mask&propTimestamp != 0 {
		b = binary.AppendVarint(b, p.Timestamp)
	}
	for _, s := range strs[6:] { // type, user id, app id, cluster id
		if mask&s.bit != 0 {
			b = appendStr(b, s.v)
		}
	}
	return b
}

func appendTable(b []byte, t map[string]any) []byte {
	b = binary.AppendUvarint(b, uint64(len(t)))
	for k, v := range t {
		b = appendStr(b, k)
		b = appendValue(b, v)
	}
	return b
}

func appendValue(b []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(b, 'V')
	case bool:
		if x {
			return append(b, 't', 1)
		}
		return append(b, 't', 0)
	case int8:
		return append(b, 'b', byte(x))
	case uint8:
		return append(b, 'B', x)
	case int16:
		return binary.BigEndian.AppendUint16(append(b, 'U'), uint16(x))
	case uint16:
		return binary.BigEndian.AppendUint16(append(b, 'u'), x)
	case int32:
		return binary.BigEndian.AppendUint32(append(b, 'I'), uint32(x))
	case uint32:
		return binary.BigEndian.AppendUint32(append(b, 'i'), x)
	case int64:
		return binary.BigEndian.AppendUint64(append(b, 'L'), uint64(x))
	case uint64:
		return binary.BigEndian.AppendUint64(append(b, 'l'), x)
	case int:
		return binary.BigEndian.AppendUint64(append(b, 'q'), uint64(x))
	case float32:
		return binary.BigEndian.AppendUint32(append(b, 'f'), math.Float32bits(x))
	case float64:
		return binary.BigEndian.AppendUint64(append(b, 'd'), math.Float64bits(x))
	case model.Decimal:
		return binary.BigEndian.AppendUint32(append(b, 'D', x.Scale), uint32(x.Value))
	case string:
		return appendStr(append(b, 'S'), x)
	case []byte:
		return appendBytes(append(b, 'x'), x)
	case time.Time:
		return binary.BigEndian.AppendUint64(append(b, 'T'), uint64(x.UnixNano()))
	case []any:
		b = binary.AppendUvarint(append(b, 'A'), uint64(len(x)))
		for _, e := range x {
			b = appendValue(b, e)
		}
		return b
	case model.Table:
		return appendTable(append(b, 'F'), x)
	case map[string]any:
		return appendTable(append(b, 'M'), x)
	case json.Number:
		return appendStr(append(b, 'n'), string(x))
	}
	// Anything else keeps the JSON representation earlier releases stored.
	raw, err := json.Marshal(v)
	if err != nil {
		raw = []byte("null")
	}
	return appendBytes(append(b, 'j'), raw)
}

type decoder struct {
	b   []byte
	err error
	// lazyRaw keeps a raw AMQP 1.0 message as it is, unparsed and sharing
	// the decoded buffer, for readers that only forward its bytes.
	lazyRaw bool
}

func (d *decoder) fail() { d.err = errCorrupt; d.b = nil }

func (d *decoder) take(n int) []byte {
	if d.err != nil || n < 0 || n > len(d.b) {
		d.fail()
		return nil
	}
	p := d.b[:n]
	d.b = d.b[n:]
	return p
}

func (d *decoder) u8() byte {
	p := d.take(1)
	if p == nil {
		return 0
	}
	return p[0]
}

func (d *decoder) u16() uint16 {
	p := d.take(2)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint16(p)
}

func (d *decoder) u32() uint32 {
	p := d.take(4)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint32(p)
}

func (d *decoder) u64() uint64 {
	p := d.take(8)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint64(p)
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) varint() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) length() int {
	n := d.uvarint()
	if n > uint64(len(d.b)) {
		d.fail()
		return 0
	}
	return int(n)
}

func (d *decoder) str() string { return string(d.take(d.length())) }

func (d *decoder) bytes() []byte { return append([]byte(nil), d.take(d.length())...) }

func (d *decoder) properties() model.Properties {
	var p model.Properties
	mask := d.u16()
	if mask&propContentType != 0 {
		p.ContentType = d.str()
	}
	if mask&propContentEncoding != 0 {
		p.ContentEncoding = d.str()
	}
	if mask&propHeaders != 0 {
		p.Headers = model.Table(d.table(0))
	}
	if mask&propDeliveryMode != 0 {
		p.DeliveryMode = d.u8()
	}
	if mask&propPriority != 0 {
		p.Priority = d.u8()
	}
	for _, f := range []struct {
		bit uint16
		dst *string
	}{{propCorrelationID, &p.CorrelationID}, {propReplyTo, &p.ReplyTo}, {propExpiration, &p.Expiration}, {propMessageID, &p.MessageID}} {
		if mask&f.bit != 0 {
			*f.dst = d.str()
		}
	}
	if mask&propTimestamp != 0 {
		p.Timestamp = d.varint()
	}
	for _, f := range []struct {
		bit uint16
		dst *string
	}{{propType, &p.Type}, {propUserID, &p.UserID}, {propAppID, &p.AppID}, {propClusterID, &p.ClusterID}} {
		if mask&f.bit != 0 {
			*f.dst = d.str()
		}
	}
	return p
}

// maxDepth bounds nested tables and arrays in a corrupt record.
const maxDepth = 64

func (d *decoder) table(depth int) map[string]any {
	n := d.uvarint()
	if depth > maxDepth || n > uint64(len(d.b)) {
		d.fail()
		return nil
	}
	t := make(map[string]any, n)
	for i := uint64(0); i < n && d.err == nil; i++ {
		k := d.str()
		t[k] = d.value(depth + 1)
	}
	return t
}

func (d *decoder) value(depth int) any {
	switch tag := d.u8(); tag {
	case 'V':
		return nil
	case 't':
		return d.u8() != 0
	case 'b':
		return int8(d.u8())
	case 'B':
		return d.u8()
	case 'U':
		return int16(d.u16())
	case 'u':
		return d.u16()
	case 'I':
		return int32(d.u32())
	case 'i':
		return d.u32()
	case 'L':
		return int64(d.u64())
	case 'l':
		return d.u64()
	case 'q':
		return int(int64(d.u64()))
	case 'f':
		return math.Float32frombits(d.u32())
	case 'd':
		return math.Float64frombits(d.u64())
	case 'D':
		scale := d.u8()
		return model.Decimal{Scale: scale, Value: int32(d.u32())}
	case 'S':
		return d.str()
	case 'x':
		return d.bytes()
	case 'T':
		return time.Unix(0, int64(d.u64())).UTC()
	case 'A':
		n := d.uvarint()
		if depth > maxDepth || n > uint64(len(d.b)) {
			d.fail()
			return nil
		}
		out := make([]any, 0, n)
		for i := uint64(0); i < n && d.err == nil; i++ {
			out = append(out, d.value(depth+1))
		}
		return out
	case 'F':
		return model.Table(d.table(depth))
	case 'M':
		return d.table(depth)
	case 'n':
		return json.Number(d.str())
	case 'j':
		var v any
		if err := json.Unmarshal(d.take(d.length()), &v); err != nil {
			d.fail()
		}
		return v
	default:
		d.fail()
		return nil
	}
}

// AppendTable appends a field table in the store's typed encoding, which
// keeps every value's AMQP type.
func AppendTable(b []byte, t map[string]any) []byte { return appendTable(b, t) }

// DecodeTable parses AppendTable's output.
func DecodeTable(b []byte) (map[string]any, error) {
	d := decoder{b: b}
	t := d.table(0)
	if d.err != nil {
		return nil, d.err
	}
	return t, nil
}
