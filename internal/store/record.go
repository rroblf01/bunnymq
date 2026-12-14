package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"

	"github.com/rroblf01/bunnymq/internal/model"
)

// A segment is a sequence of records:
//
//	magic  uint32  "BMQ2"
//	length uint32  payload length
//	crc    uint32  CRC-32C of the payload
//	flags  uint8   bit 0 set when the message was acknowledged
//	payload
//
// The flags byte is outside the checksum so an acknowledgement is a one-byte
// write in place. The payload is a message, encoded as described in codec.go.
const (
	recordMagicV2 = 0x424D5132 // "BMQ2"
	headerLen     = 13
	flagsOffset   = 12
	flagAcked     = 1
	// flagTransient marks a record written only to page a message out of
	// memory: it is not recovered after a restart.
	flagTransient = 2
	maxRecordLen  = 256 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// recordMeta is the JSON metadata of payloads written by releases up to 1.x.
type recordMeta struct {
	Exchange   string           `json:"exchange"`
	RoutingKey string           `json:"routing_key"`
	Properties model.Properties `json:"properties"`
}

// appendRecord appends the encoded record for e to buf.
func appendRecord(buf []byte, e model.Entry) ([]byte, error) { return appendRecordFlags(buf, e, 0) }

func appendRecordFlags(buf []byte, e model.Entry, flags byte) ([]byte, error) {
	start := len(buf)
	buf = binary.BigEndian.AppendUint32(buf, recordMagicV2)
	buf = append(buf, 0, 0, 0, 0, 0, 0, 0, 0, 0) // length, crc and flags, filled below
	p := len(buf)
	buf = appendPayload(buf, e)
	payloadLen := len(buf) - p
	if payloadLen > maxRecordLen {
		return buf[:start], errors.New("store: message too large")
	}
	binary.BigEndian.PutUint32(buf[start+4:start+8], uint32(payloadLen))
	binary.BigEndian.PutUint32(buf[start+8:start+12], crc32.Checksum(buf[p:], crcTable))
	buf[start+flagsOffset] = flags
	return buf, nil
}

// payloadSizeHint estimates the size of m's payload, to allocate it once.
func payloadSizeHint(m *model.Message) int {
	n := 64 + len(m.Exchange) + len(m.RoutingKey) + len(m.Body)
	if a := m.AMQP10; a != nil {
		n += len(a.Raw)
	}
	return n
}

// appendPayload appends the encoded message of e (a record's payload).
func appendPayload(buf []byte, e model.Entry) []byte {
	buf = append(buf, 'N')
	buf = binary.BigEndian.AppendUint64(buf, e.ID)
	buf = binary.BigEndian.AppendUint64(buf, uint64(e.Enqueued))
	buf = binary.BigEndian.AppendUint64(buf, uint64(e.Expires))
	if e.Redelivered {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = appendStr(buf, e.Message.Exchange)
	buf = appendStr(buf, e.Message.RoutingKey)
	if a := e.Message.AMQP10; a != nil && a.Raw != nil {
		// Everything else is parsed from the raw message again.
		buf = appendProperties(buf, &model.Properties{})
		buf = appendBytes(buf, nil)
		return appendExtension(buf, e.Message)
	}
	buf = appendProperties(buf, &e.Message.Properties)
	if a := e.Message.AMQP10; a != nil && a.BodyInBare {
		buf = appendBytes(buf, nil) // the body is stored once, in the AMQP 1.0 message
	} else {
		buf = appendBytes(buf, e.Message.Body)
	}
	return appendExtension(buf, e.Message)
}

// decodeMessage parses a message payload. The body is copied.
func decodeMessage(payload []byte) (model.Entry, bool) {
	return decodeMessageWith(payload, false)
}

// decodeMessageWith parses a message payload; with lazyRaw a raw AMQP 1.0
// message is kept unparsed and shares payload.
func decodeMessageWith(payload []byte, lazyRaw bool) (model.Entry, bool) {
	if len(payload) > 0 && payload[0] == 'M' {
		return decodeJSONMessage(payload)
	}
	if len(payload) < 26 || payload[0] != 'N' {
		return model.Entry{}, false
	}
	d := &decoder{b: payload[26:], lazyRaw: lazyRaw}
	e := model.Entry{
		ID:          binary.BigEndian.Uint64(payload[1:9]),
		Enqueued:    model.Stamp(binary.BigEndian.Uint64(payload[9:17])),
		Expires:     model.Stamp(binary.BigEndian.Uint64(payload[17:25])),
		Redelivered: payload[25] != 0,
	}
	msg := &model.Message{Exchange: d.str(), RoutingKey: d.str()}
	msg.Properties = d.properties()
	msg.Body = d.bytes()
	d.extension(msg)
	if d.err != nil {
		return model.Entry{}, false
	}
	e.Message = msg
	return e, true
}

// decodeJSONMessage parses the payload format of releases up to 1.x.
func decodeJSONMessage(payload []byte) (model.Entry, bool) {
	if len(payload) < 34 || payload[0] != 'M' {
		return model.Entry{}, false
	}
	id := binary.BigEndian.Uint64(payload[1:9])
	enq := model.Stamp(binary.BigEndian.Uint64(payload[9:17]))
	expires := model.Stamp(binary.BigEndian.Uint64(payload[17:25]))
	redelivered := payload[25] != 0
	metaLen := int(binary.BigEndian.Uint32(payload[26:30]))
	if metaLen < 0 || 30+metaLen+4 > len(payload) {
		return model.Entry{}, false
	}
	var meta recordMeta
	if err := json.Unmarshal(payload[30:30+metaLen], &meta); err != nil {
		return model.Entry{}, false
	}
	bodyLen := int(binary.BigEndian.Uint32(payload[30+metaLen : 34+metaLen]))
	bodyStart := 34 + metaLen
	if bodyLen < 0 || bodyStart+bodyLen > len(payload) {
		return model.Entry{}, false
	}
	return model.Entry{
		ID: id, Enqueued: enq, Expires: expires, Redelivered: redelivered,
		Message: &model.Message{
			Exchange:   meta.Exchange,
			RoutingKey: meta.RoutingKey,
			Properties: meta.Properties,
			Body:       append([]byte(nil), payload[bodyStart:bodyStart+bodyLen]...),
		},
	}, true
}

// The message may be followed by an extension, absent from records written
// by earlier releases:
//
//	'X' flags uint8
//	  bit 0: uvarint delivery count
//	  bit 1: the AMQP 1.0 message: uint8 header flags (bit 0 header present,
//	         bit 1 durable), varint priority, varint ttl, bytes annotations,
//	         bytes bare message, and when header flags bit 2 is set the body
//	         offset in the bare message (the stored body is then empty and
//	         its length is the rest of the varint pair)
const (
	extDeliveryCount = 1
	extAMQP10        = 2
	extMQTT          = 4
	extRaw           = 8
)

// DecodeRawMessage rebuilds a message from the bytes a stream protocol
// client published (model.AMQP10.Raw); the AMQP 1.0 package sets it.
var DecodeRawMessage func(raw []byte) *model.Message

func appendExtension(b []byte, m *model.Message) []byte {
	var flags byte
	if m.DeliveryCount != 0 {
		flags |= extDeliveryCount
	}
	raw := m.AMQP10 != nil && m.AMQP10.Raw != nil
	if raw {
		flags |= extRaw
	} else if m.AMQP10 != nil {
		flags |= extAMQP10
	}
	if m.MQTT != nil {
		flags |= extMQTT
	}
	if flags == 0 {
		return b
	}
	b = append(b, 'X', flags)
	if flags&extDeliveryCount != 0 {
		b = binary.AppendUvarint(b, uint64(m.DeliveryCount))
	}
	if raw {
		b = appendBytes(b, m.AMQP10.Raw)
	} else if a := m.AMQP10; a != nil {
		var hf byte
		if a.HasHeader {
			hf |= 1
		}
		if a.Durable {
			hf |= 2
		}
		if a.BodyInBare {
			hf |= 4
		}
		b = append(b, hf)
		b = binary.AppendVarint(b, int64(a.Priority))
		b = binary.AppendVarint(b, a.TTL)
		b = appendBytes(b, a.Annotations)
		b = appendBytes(b, a.Bare)
		if a.BodyInBare {
			b = binary.AppendUvarint(b, uint64(a.BodyOffset))
			b = binary.AppendUvarint(b, uint64(len(m.Body)))
		}
	}
	if q := m.MQTT; q != nil {
		b = appendBytes(b, q.Props)
		b = binary.AppendVarint(b, q.Expiry)
		b = binary.AppendVarint(b, q.Published)
	}
	return b
}

func (d *decoder) extension(m *model.Message) {
	if d.err != nil || len(d.b) == 0 {
		return
	}
	if d.u8() != 'X' {
		d.fail()
		return
	}
	flags := d.u8()
	if flags&extDeliveryCount != 0 {
		m.DeliveryCount = uint32(d.uvarint())
	}
	if flags&extAMQP10 != 0 {
		d.amqp10(m)
	}
	if flags&extRaw != 0 {
		if d.lazyRaw {
			raw := d.take(d.length())
			if d.err == nil {
				m.AMQP10 = &model.AMQP10{Raw: raw[:len(raw):len(raw)], Priority: -1, TTL: -1}
			}
		} else if raw := d.bytes(); d.err == nil {
			rebuildRaw(m, raw)
		}
	}
	if flags&extMQTT != 0 && d.err == nil {
		q := &model.MQTT{Props: d.bytes()}
		q.Expiry = d.varint()
		q.Published = d.varint()
		m.MQTT = q
	}
}

// rebuildRaw replaces m by the message parsed from raw, keeping its routing
// and delivery count.
func rebuildRaw(m *model.Message, raw []byte) {
	var nm *model.Message
	if DecodeRawMessage != nil {
		nm = DecodeRawMessage(raw)
	}
	if nm == nil {
		nm = &model.Message{Body: raw, AMQP10: &model.AMQP10{Priority: -1, TTL: -1}}
	}
	nm.AMQP10.Raw = raw
	nm.Exchange, nm.RoutingKey, nm.DeliveryCount = m.Exchange, m.RoutingKey, m.DeliveryCount
	*m = *nm
}

func (d *decoder) amqp10(m *model.Message) {
	hf := d.u8()
	a := &model.AMQP10{
		HasHeader: hf&1 != 0, Durable: hf&2 != 0, BodyInBare: hf&4 != 0,
		Priority: int16(d.varint()), TTL: d.varint(),
	}
	if ann := d.bytes(); len(ann) > 0 {
		a.Annotations = ann
	}
	a.Bare = d.bytes()
	if a.BodyInBare {
		off, n := d.uvarint(), d.uvarint()
		if d.err != nil || off+n > uint64(len(a.Bare)) {
			d.fail()
			return
		}
		a.BodyOffset = int(off)
		m.Body = a.Bare[off : off+n : off+n]
	}
	m.AMQP10 = a
}

// AppendEntry appends an entry in the form the nodes of a cluster exchange:
// its delivery counts, then the record payload.
func AppendEntry(buf []byte, e model.Entry) []byte {
	buf = binary.AppendUvarint(buf, uint64(e.Acquired))
	buf = binary.AppendUvarint(buf, uint64(e.Failed))
	return appendPayload(buf, e)
}

// DecodeEntry parses AppendEntry's output. The body is copied.
func DecodeEntry(b []byte) (model.Entry, bool) {
	acquired, n := binary.Uvarint(b)
	if n <= 0 {
		return model.Entry{}, false
	}
	b = b[n:]
	failed, n := binary.Uvarint(b)
	if n <= 0 {
		return model.Entry{}, false
	}
	e, ok := decodeMessage(b[n:])
	if !ok {
		return model.Entry{}, false
	}
	e.Acquired, e.Failed = uint32(acquired), uint32(failed)
	if e.Message != nil {
		e.Size = len(e.Message.Body)
		e.Priority = e.Message.Properties.Priority
	}
	return e, true
}
