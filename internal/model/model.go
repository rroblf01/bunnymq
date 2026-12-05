// Package model contains the protocol-neutral message and metadata types
// shared by the broker core and every protocol adapter.
package model

import "time"

// Table is an AMQP-style field table: string keys mapped to typed values.
type Table map[string]any

// Properties holds message properties common to the supported protocols.
type Properties struct {
	ContentType     string
	ContentEncoding string
	Headers         Table
	DeliveryMode    uint8
	Priority        uint8
	CorrelationID   string
	ReplyTo         string
	Expiration      string
	MessageID       string
	Timestamp       int64
	Type            string
	UserID          string
	AppID           string
	ClusterID       string
}

// Message is an immutable message body plus its metadata. It may be shared by
// several queues after a fanout, so consumers must not mutate it.
type Message struct {
	Exchange   string
	RoutingKey string
	Properties Properties
	Body       []byte
}

// Decimal is the AMQP decimal field type.
type Decimal struct {
	Scale uint8
	Value int32
}

// Entry is a message queued for delivery. Redelivered is per queue entry, not
// part of the immutable message.
type Entry struct {
	ID          uint64
	Message     *Message
	Enqueued    time.Time
	Expires     time.Time
	Redelivered bool
}

// Clone returns a shallow copy whose headers map is copied.
func (m *Message) Clone() *Message {
	c := *m
	if m.Properties.Headers != nil {
		c.Properties.Headers = make(Table, len(m.Properties.Headers))
		for k, v := range m.Properties.Headers {
			c.Properties.Headers[k] = v
		}
	}
	return &c
}

// Persistent reports whether the message should survive a broker restart when
// it is placed on a durable queue.
func (m *Message) Persistent() bool {
	return m.Properties.DeliveryMode == 2
}

// Expiry returns the absolute expiry time derived from the AMQP expiration
// property (milliseconds as a string). A zero time means no expiry.
func (m *Message) Expiry() time.Time {
	if m.Properties.Expiration == "" {
		return time.Time{}
	}
	var ms int64
	for _, r := range m.Properties.Expiration {
		if r < '0' || r > '9' {
			return time.Time{}
		}
		ms = ms*10 + int64(r-'0')
		if ms > 1<<62 {
			return time.Time{}
		}
	}
	if ms <= 0 {
		return time.Time{}
	}
	return time.Now().Add(time.Duration(ms) * time.Millisecond)
}
