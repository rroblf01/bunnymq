package broker

import (
	"sort"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// MQTT retained messages are kept per vhost and persisted, as RabbitMQ's
// default retained message store (rabbit_mqtt_retained_msg_store_dets)
// does: they survive a restart and go away with their vhost.

// retainedLogName is the message store holding a vhost's retained messages.
const retainedLogName = "\x00mqtt-retained"

// Headers recording a retained message's topic and QoS in the store.
const (
	retainedTopicHeader = "x-mqtt-retained-topic"
	retainedQoSHeader   = "x-mqtt-retained-qos"
)

// RetainedMessage is an MQTT retained message.
type RetainedMessage struct {
	Topic   string
	Message *model.Message
	QoS     byte
	// Expires is when the message expires (MQTT 5 message expiry), or zero.
	Expires time.Time
}

type retainedEntry struct {
	RetainedMessage
	loc uint64
}

type retainedStore struct {
	v      *VHost
	mu     sync.Mutex
	msgs   map[string]*retainedEntry
	log    *store.QueueLog
	closed bool
}

func newRetainedStore(v *VHost) *retainedStore {
	return &retainedStore{v: v, msgs: make(map[string]*retainedEntry)}
}

// recover loads the retained messages a previous run persisted.
func (rs *retainedStore) recover() error {
	b := rs.v.broker
	if b.store == nil || !b.store.HasQueue(rs.v.Name, retainedLogName) {
		return nil
	}
	log, entries, err := b.store.OpenQueue(rs.v.Name, retainedLogName, false, -1)
	if err != nil {
		return err
	}
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.log = log
	now := time.Now()
	for _, e := range entries {
		topic, _ := e.Message.Properties.Headers[retainedTopicHeader].(string)
		if topic == "" || (!e.Expires.IsZero() && !e.Expires.After(model.StampOf(now))) {
			log.Ack(e.Loc)
			continue
		}
		if old := rs.msgs[topic]; old != nil {
			log.Ack(old.loc) // replaced before a crash
		}
		qos := byte(0)
		if q, ok := e.Message.Properties.Headers[retainedQoSHeader].(int64); ok {
			qos = byte(q)
		}
		msg := e.Message.Clone()
		delete(msg.Properties.Headers, retainedTopicHeader)
		delete(msg.Properties.Headers, retainedQoSHeader)
		rs.msgs[topic] = &retainedEntry{RetainedMessage{topic, msg, qos, e.Expires.Time()}, e.Loc}
	}
	return nil
}

// SetRetained retains msg for topic, replacing the previous retained
// message; an empty body clears it, as MQTT specifies.
func (v *VHost) SetRetained(topic string, msg *model.Message, qos byte, expires time.Time) *Error {
	return v.retained.set(topic, msg, qos, expires)
}

func (rs *retainedStore) set(topic string, msg *model.Message, qos byte, expires time.Time) *Error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return nil
	}
	if old := rs.msgs[topic]; old != nil {
		delete(rs.msgs, topic)
		if rs.log != nil && old.loc != 0 {
			rs.log.Ack(old.loc)
		}
	}
	if len(msg.Body) == 0 {
		return nil
	}
	e := &retainedEntry{RetainedMessage: RetainedMessage{topic, msg, qos, expires}}
	if rs.v.broker.store != nil {
		if rs.log == nil {
			log, left, err := rs.v.broker.store.OpenQueue(rs.v.Name, retainedLogName, false, -1)
			if err != nil {
				return errf(CodeInternalError, "cannot open retained message store: %v", err)
			}
			for _, l := range left {
				log.Ack(l.Loc) // left over by a store that was not recovered
			}
			rs.log = log
		}
		stored := msg.Clone()
		if stored.Properties.Headers == nil {
			stored.Properties.Headers = model.Table{}
		}
		stored.Properties.Headers[retainedTopicHeader] = topic
		stored.Properties.Headers[retainedQoSHeader] = int64(qos)
		loc, err := rs.log.Append(model.Entry{ID: rs.v.broker.NextID(), Message: stored, Enqueued: model.StampOf(time.Now()), Expires: model.StampOf(expires)}, nil)
		if err != nil {
			return errf(CodeInternalError, "cannot persist retained message: %v", err)
		}
		e.loc = loc
	}
	rs.msgs[topic] = e
	return nil
}

// RetainedMessages returns the unexpired retained messages whose topic
// matches, sorted by topic.
func (v *VHost) RetainedMessages(match func(topic string) bool) []RetainedMessage {
	return v.retained.match(match)
}

func (rs *retainedStore) match(match func(string) bool) []RetainedMessage {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	now := time.Now()
	var out []RetainedMessage
	for topic, e := range rs.msgs {
		if !e.Expires.IsZero() && !e.Expires.After(now) {
			delete(rs.msgs, topic)
			if rs.log != nil && e.loc != 0 {
				rs.log.Ack(e.loc)
			}
			continue
		}
		if match(topic) {
			out = append(out, e.RetainedMessage)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}

// close closes the store; with destroy the persisted messages are deleted
// (the vhost is gone).
func (rs *retainedStore) close(destroy bool) {
	rs.mu.Lock()
	if rs.closed {
		rs.mu.Unlock()
		return
	}
	rs.closed = true
	log := rs.log
	rs.log = nil
	clear(rs.msgs)
	rs.mu.Unlock()
	if log != nil {
		_ = log.Close()
	}
	if destroy && rs.v.broker.store != nil {
		_ = rs.v.broker.store.DeleteQueue(rs.v.Name, retainedLogName)
	}
}
