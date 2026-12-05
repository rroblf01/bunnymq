package amqp

import (
	"encoding/binary"
	"errors"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Content header property flags.
const (
	flagContentType     = 1 << 15
	flagContentEncoding = 1 << 14
	flagHeaders         = 1 << 13
	flagDeliveryMode    = 1 << 12
	flagPriority        = 1 << 11
	flagCorrelationID   = 1 << 10
	flagReplyTo         = 1 << 9
	flagExpiration      = 1 << 8
	flagMessageID       = 1 << 7
	flagTimestamp       = 1 << 6
	flagType            = 1 << 5
	flagUserID          = 1 << 4
	flagAppID           = 1 << 3
	flagClusterID       = 1 << 2
	flagContinuation    = 1 << 0
)

// EncodeContentHeader encodes the content header frame payload for a message.
func EncodeContentHeader(msg *model.Message, bodySize uint64) []byte {
	w := NewWriter()
	w.U16(ClassBasic)
	w.U16(0) // weight
	w.U64(bodySize)

	p := &msg.Properties
	var flags uint16
	if p.ContentType != "" {
		flags |= flagContentType
	}
	if p.ContentEncoding != "" {
		flags |= flagContentEncoding
	}
	if p.Headers != nil {
		flags |= flagHeaders
	}
	if p.DeliveryMode != 0 {
		flags |= flagDeliveryMode
	}
	if p.Priority != 0 {
		flags |= flagPriority
	}
	if p.CorrelationID != "" {
		flags |= flagCorrelationID
	}
	if p.ReplyTo != "" {
		flags |= flagReplyTo
	}
	if p.Expiration != "" {
		flags |= flagExpiration
	}
	if p.MessageID != "" {
		flags |= flagMessageID
	}
	if p.Timestamp != 0 {
		flags |= flagTimestamp
	}
	if p.Type != "" {
		flags |= flagType
	}
	if p.UserID != "" {
		flags |= flagUserID
	}
	if p.AppID != "" {
		flags |= flagAppID
	}
	if p.ClusterID != "" {
		flags |= flagClusterID
	}
	w.U16(flags)

	if flags&flagContentType != 0 {
		w.ShortStr(p.ContentType)
	}
	if flags&flagContentEncoding != 0 {
		w.ShortStr(p.ContentEncoding)
	}
	if flags&flagHeaders != 0 {
		w.Table(p.Headers)
	}
	if flags&flagDeliveryMode != 0 {
		w.U8(p.DeliveryMode)
	}
	if flags&flagPriority != 0 {
		w.U8(p.Priority)
	}
	if flags&flagCorrelationID != 0 {
		w.ShortStr(p.CorrelationID)
	}
	if flags&flagReplyTo != 0 {
		w.ShortStr(p.ReplyTo)
	}
	if flags&flagExpiration != 0 {
		w.ShortStr(p.Expiration)
	}
	if flags&flagMessageID != 0 {
		w.ShortStr(p.MessageID)
	}
	if flags&flagTimestamp != 0 {
		w.U64(uint64(p.Timestamp))
	}
	if flags&flagType != 0 {
		w.ShortStr(p.Type)
	}
	if flags&flagUserID != 0 {
		w.ShortStr(p.UserID)
	}
	if flags&flagAppID != 0 {
		w.ShortStr(p.AppID)
	}
	if flags&flagClusterID != 0 {
		w.ShortStr(p.ClusterID)
	}
	return w.Bytes()
}

// DecodeContentHeader decodes a content header frame payload.
func DecodeContentHeader(payload []byte) (uint64, model.Properties, error) {
	var props model.Properties
	r := NewReader(payload)
	classID := r.U16()
	if classID != ClassBasic {
		return 0, props, errors.New("amqp: unexpected content class")
	}
	_ = r.U16() // weight
	bodySize := r.U64()
	flags := r.U16()
	for flags&flagContinuation != 0 {
		flags = r.U16()
	}
	if flags&flagContentType != 0 {
		props.ContentType = r.ShortStr()
	}
	if flags&flagContentEncoding != 0 {
		props.ContentEncoding = r.ShortStr()
	}
	if flags&flagHeaders != 0 {
		props.Headers = r.Table()
	}
	if flags&flagDeliveryMode != 0 {
		props.DeliveryMode = r.U8()
	}
	if flags&flagPriority != 0 {
		props.Priority = r.U8()
	}
	if flags&flagCorrelationID != 0 {
		props.CorrelationID = r.ShortStr()
	}
	if flags&flagReplyTo != 0 {
		props.ReplyTo = r.ShortStr()
	}
	if flags&flagExpiration != 0 {
		props.Expiration = r.ShortStr()
	}
	if flags&flagMessageID != 0 {
		props.MessageID = r.ShortStr()
	}
	if flags&flagTimestamp != 0 {
		props.Timestamp = int64(r.U64())
	}
	if flags&flagType != 0 {
		props.Type = r.ShortStr()
	}
	if flags&flagUserID != 0 {
		props.UserID = r.ShortStr()
	}
	if flags&flagAppID != 0 {
		props.AppID = r.ShortStr()
	}
	if flags&flagClusterID != 0 {
		props.ClusterID = r.ShortStr()
	}
	if r.Err() != nil {
		return 0, props, r.Err()
	}
	return bodySize, props, nil
}

// ParsePropertyFlags is exposed for tests.
func ParsePropertyFlags(b []byte) uint16 {
	if len(b) < 2 {
		return 0
	}
	return binary.BigEndian.Uint16(b)
}
