package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"time"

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
	buf = append(buf, 'N')
	buf = binary.BigEndian.AppendUint64(buf, e.ID)
	buf = binary.BigEndian.AppendUint64(buf, uint64(unixNano(e.Enqueued)))
	buf = binary.BigEndian.AppendUint64(buf, uint64(unixNano(e.Expires)))
	if e.Redelivered {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = appendStr(buf, e.Message.Exchange)
	buf = appendStr(buf, e.Message.RoutingKey)
	buf = appendProperties(buf, &e.Message.Properties)
	buf = appendBytes(buf, e.Message.Body)
	payloadLen := len(buf) - p
	if payloadLen > maxRecordLen {
		return buf[:start], errors.New("store: message too large")
	}
	binary.BigEndian.PutUint32(buf[start+4:start+8], uint32(payloadLen))
	binary.BigEndian.PutUint32(buf[start+8:start+12], crc32.Checksum(buf[p:], crcTable))
	buf[start+flagsOffset] = flags
	return buf, nil
}

// decodeMessage parses a message payload. The body is copied.
func decodeMessage(payload []byte) (model.Entry, bool) {
	if len(payload) > 0 && payload[0] == 'M' {
		return decodeJSONMessage(payload)
	}
	if len(payload) < 26 || payload[0] != 'N' {
		return model.Entry{}, false
	}
	d := &decoder{b: payload[26:]}
	e := model.Entry{
		ID:          binary.BigEndian.Uint64(payload[1:9]),
		Enqueued:    unixTime(int64(binary.BigEndian.Uint64(payload[9:17]))),
		Expires:     unixTime(int64(binary.BigEndian.Uint64(payload[17:25]))),
		Redelivered: payload[25] != 0,
	}
	msg := &model.Message{Exchange: d.str(), RoutingKey: d.str()}
	msg.Properties = d.properties()
	msg.Body = d.bytes()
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
	enq := unixTime(int64(binary.BigEndian.Uint64(payload[9:17])))
	expires := unixTime(int64(binary.BigEndian.Uint64(payload[17:25])))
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

func unixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func unixTime(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}
