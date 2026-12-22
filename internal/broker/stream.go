package broker

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// Stream queues (x-queue-type=stream) follow RabbitMQ's: an append-only log
// read without removing messages. Every consumer reads from its own offset,
// given by x-stream-offset, at most its prefetch count of unacknowledged
// messages; acknowledging (or rejecting) a delivery only returns credit.

// StreamOffsetKind is the kind of an x-stream-offset specification.
type StreamOffsetKind int

const (
	StreamNext StreamOffsetKind = iota // the default
	StreamFirst
	StreamLast
	StreamOffset    // an absolute offset
	StreamTimestamp // a point in time
)

// StreamSpec is a stream consumer's starting point and filter.
type StreamSpec struct {
	Kind      StreamOffsetKind
	Offset    uint64
	Timestamp time.Time
	Filter    *store.StreamFilter
	// Match, when set, skips the messages it rejects without using credit
	// (AMQP 1.0 property filter expressions).
	Match func(*model.Message) bool
}

var intervalRE = regexp.MustCompile(`^([0-9]+)([YMDhms])$`)

// ParseStreamConsumerArgs reads x-stream-offset, x-stream-filter and
// x-stream-match-unfiltered from basic.consume arguments, refusing what
// RabbitMQ refuses for stream queues.
func (q *Queue) ParseStreamConsumerArgs(args model.Table) (*StreamSpec, *Error) {
	invalid := func(key, detail string) *Error {
		return errf(CodePreconditionFail, "invalid arg '%s' for queue '%s' in vhost '%s': %s", key, q.Name, q.VHost.Name, detail)
	}
	if _, ok := args["x-priority"]; ok {
		return nil, errf(CodePreconditionFail, "invalid arg 'x-priority' for queue '%s' in vhost '%s' of queue type rabbit_stream_queue", q.Name, q.VHost.Name)
	}
	spec := &StreamSpec{}
	if v, ok := args["x-stream-offset"]; ok {
		switch x := v.(type) {
		case string:
			switch x {
			case "first":
				spec.Kind = StreamFirst
			case "last":
				spec.Kind = StreamLast
			case "next":
				spec.Kind = StreamNext
			default:
				m := intervalRE.FindStringSubmatch(x)
				if m == nil {
					return nil, invalid("x-stream-offset", fmt.Sprintf("{invalid_stream_offset_arg,{longstr,<<\"%s\">>}}", x))
				}
				n, _ := strconv.ParseInt(m[1], 10, 64)
				spec.Kind = StreamTimestamp
				spec.Timestamp = time.Now().Add(-intervalDuration(n, m[2]))
			}
		case time.Time:
			spec.Kind, spec.Timestamp = StreamTimestamp, x
		case bool, float32, float64, model.Table, []any, nil, []byte:
			return nil, invalid("x-stream-offset", fmt.Sprintf("{invalid_stream_offset_arg,{%s,%v}}", fieldType(v), v))
		default:
			n := intArg(v)
			if n < 0 {
				spec.Kind = StreamFirst
			} else {
				spec.Kind, spec.Offset = StreamOffset, uint64(n)
			}
		}
	}
	var values []string
	switch f := args["x-stream-filter"].(type) {
	case string:
		values = []string{f}
	case []any:
		for _, v := range f {
			if s, ok := v.(string); ok {
				values = append(values, s)
			}
		}
	}
	if len(values) > 0 {
		match, _ := args["x-stream-match-unfiltered"].(bool)
		spec.Filter = &store.StreamFilter{Values: values, MatchUnfiltered: match}
	}
	return spec, nil
}

func intervalDuration(n int64, unit string) time.Duration {
	day := 24 * time.Hour
	switch unit {
	case "Y":
		return time.Duration(n) * 365 * day
	case "M":
		return time.Duration(n) * 30 * day
	case "D":
		return time.Duration(n) * day
	case "h":
		return time.Duration(n) * time.Hour
	case "m":
		return time.Duration(n) * time.Minute
	}
	return time.Duration(n) * time.Second
}

var maxAgeRE = regexp.MustCompile(`^[0-9]+[YMDhms]$`)

// parseMaxAge parses an x-max-age value such as "7D".
func parseMaxAge(s string) (time.Duration, bool) {
	m := intervalRE.FindStringSubmatch(s)
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || n > math.MaxInt32 {
		return 0, false
	}
	return intervalDuration(n, m[2]), true
}

// streamOnlyArgs are refused for stream queues, as by rabbit_stream_queue.
var streamRefusedArgs = []string{
	"x-expires", "x-message-ttl", "x-max-length", "x-dead-letter-exchange",
	"x-dead-letter-routing-key", "x-dead-letter-strategy", "x-overflow",
	"x-max-priority", "x-single-active-consumer", "x-queue-mode",
	"x-delivery-limit", "x-consumer-timeout",
}

// The bounds RabbitMQ sets on x-stream-max-segment-size-bytes.
const (
	MinStreamSegmentBytes = 4096
	MaxStreamSegmentBytes = 3_000_000_000
)

// validateStream checks the flags and arguments of a stream declaration.
func validateStream(vhost, queue string, durable, exclusive, autoDelete bool, args model.Table) *Error {
	property := func(p string) *Error {
		return errf(CodePreconditionFail, "invalid property '%s' for queue '%s' in vhost '%s'", p, queue, vhost)
	}
	switch {
	case exclusive:
		return property("exclusive-owner")
	case autoDelete:
		return property("auto-delete")
	case !durable:
		return property("non-durable")
	}
	for _, key := range streamRefusedArgs {
		if _, ok := args[key]; ok {
			return errf(CodePreconditionFail, "invalid arg '%s' for queue '%s' in vhost '%s' of queue type rabbit_stream_queue", key, queue, vhost)
		}
	}
	if v, ok := args["x-max-age"]; ok {
		s, isStr := v.(string)
		if !isStr {
			return errf(CodePreconditionFail, "invalid arg 'x-max-age' for queue '%s' in vhost '%s': {unacceptable_type,%s}", queue, vhost, fieldType(v))
		}
		if _, ok := parseMaxAge(s); !ok || !maxAgeRE.MatchString(s) {
			return errf(CodePreconditionFail, "invalid arg 'x-max-age' for queue '%s' in vhost '%s': invalid_max_age", queue, vhost)
		}
	}
	if v, ok := args["x-stream-filter-size-bytes"]; ok {
		if n, isInt := wholeNumber(v); !isInt || n < 16 || n > 255 {
			return errf(CodePreconditionFail, "Invalid value for x-stream-filter-size-bytes")
		}
	}
	for _, key := range []string{"x-stream-max-segment-size-bytes", "x-initial-cluster-size"} {
		if v, ok := args[key]; ok {
			n, isInt := wholeNumber(v)
			if !isInt || n <= 0 {
				return errf(CodePreconditionFail, "invalid arg '%s' for queue '%s' in vhost '%s': {value_zero,%v}", key, queue, vhost, v)
			}
			if key != "x-stream-max-segment-size-bytes" {
				continue
			}
			if n < MinStreamSegmentBytes {
				return errf(CodePreconditionFail, "Value for x-stream-max-segment-size-bytes is below the minimum of %d", MinStreamSegmentBytes)
			}
			if n > MaxStreamSegmentBytes {
				return errf(CodePreconditionFail, "Exceeded max value for x-stream-max-segment-size-bytes")
			}
		}
	}
	return nil
}

// streamRetention returns the log settings of the queue options.
func streamRetention(o QueueOptions) store.StreamRetention {
	return store.StreamRetention{
		MaxSegmentBytes: o.StreamSegmentBytes, MaxBytes: o.MaxLengthBytes,
		MaxAge: o.MaxAge, FilterBytes: o.StreamFilterBytes,
	}
}

// streamQueue is the stream state of a Queue.
type streamQueue struct {
	q   *Queue
	log *store.StreamLog
	// rep is set when the stream is replicated: publishes go through its
	// Raft group, and the log is written by the group's state machine.
	rep *streamGroup

	mu      sync.Mutex
	readers map[*Consumer]*streamConsumer
}

type streamConsumer struct {
	c    *Consumer
	wake chan struct{}
	stop chan struct{}
	done chan struct{}
}

func openStream(q *Queue) (*streamQueue, error) {
	v := q.VHost
	// Like RabbitMQ (osiris), a stream is not fsynced before its publishers
	// are confirmed: the operating system writes it out. sync_writes applies
	// to queues.
	log, err := v.broker.store.OpenStream(v.Name, q.storeName(), false, streamRetention(q.Opts))
	if err != nil {
		return nil, err
	}
	return &streamQueue{q: q, log: log, readers: make(map[*Consumer]*streamConsumer)}, nil
}

// append stores a published message; d is released once it is on disk.
func (s *streamQueue) append(e model.Entry, d *durability) (bool, *Error) {
	if s.rep != nil {
		return s.appendReplicated(e, d)
	}
	var done func()
	if d != nil {
		d.add()
		done = d.release
	}
	// RabbitMQ reads the value as an x-header: the message annotation of an
	// AMQP 1.0 message, a header of any other.
	var filter string
	if a := e.Message.AMQP10; a != nil {
		filter = a.StreamFilter
	} else {
		filter, _ = e.Message.Properties.Headers["x-stream-filter-value"].(string)
	}
	// RabbitMQ stores the AMQP 1.0 form, whose header says the message is
	// not durable: read back over AMQP 0-9-1 it has delivery mode 1.
	msg := e.Message
	if msg.AMQP10 == nil && msg.Properties.DeliveryMode == 0 {
		msg = msg.Clone()
		msg.Properties.DeliveryMode = 1
	}
	if err := s.log.Append(msg, filter, done); err != nil {
		if done != nil {
			done()
		}
		return false, errf(CodeInternalError, "cannot write to stream: %v", err)
	}
	s.q.mu.Lock()
	s.q.stats.Publish++
	s.q.mu.Unlock()
	return true, nil
}

// streamMessage returns the message as the stream stores it and its filter
// value.
func streamMessage(e model.Entry) (*model.Message, string) {
	// RabbitMQ reads the value as an x-header: the message annotation of an
	// AMQP 1.0 message, a header of any other.
	var filter string
	if a := e.Message.AMQP10; a != nil {
		filter = a.StreamFilter
	} else {
		filter, _ = e.Message.Properties.Headers["x-stream-filter-value"].(string)
	}
	// RabbitMQ stores the AMQP 1.0 form, whose header says the message is
	// not durable: read back over AMQP 0-9-1 it has delivery mode 1.
	msg := e.Message
	if msg.AMQP10 == nil && msg.Properties.DeliveryMode == 0 {
		msg = msg.Clone()
		msg.Properties.DeliveryMode = 1
	}
	return msg, filter
}

// appendReplicated proposes a published message to the stream's group; d is
// released once the entry commits, or rejected if it cannot.
func (s *streamQueue) appendReplicated(e model.Entry, d *durability) (bool, *Error) {
	msg, filter := streamMessage(e)
	if d != nil {
		d.add()
	}
	s.rep.publish(&streamPub{msg: msg, filter: filter, done: func(out byte, err error) {
		if d != nil {
			if err != nil || out == store.ItemRejected {
				d.reject()
			}
			d.release()
		}
	}})
	return true, nil
}

// start begins delivering to a consumer from its x-stream-offset.
func (s *streamQueue) start(c *Consumer) {
	spec := c.Stream
	if spec == nil {
		spec = &StreamSpec{}
	}
	var offset uint64
	switch spec.Kind {
	case StreamFirst:
		offset, _, _ = s.log.Bounds()
	case StreamLast:
		offset = s.log.LastChunk()
	case StreamOffset:
		first, next, _ := s.log.Bounds()
		offset = min(max(spec.Offset, first), next)
	case StreamTimestamp:
		offset = s.log.OffsetAt(spec.Timestamp)
	default:
		_, offset, _ = s.log.Bounds()
	}
	sc := &streamConsumer{c: c, wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	s.mu.Lock()
	s.readers[c] = sc
	s.mu.Unlock()
	go s.read(sc, s.log.NewReader(offset, spec.Filter))
}

// read delivers messages to one consumer while it has credit.
func (s *streamQueue) read(sc *streamConsumer, r *store.StreamReader) {
	defer close(sc.done)
	defer r.Close()
	q, c := s.q, sc.c
	for {
		// Wait for credit; a connection's backlog can change without a
		// notification, so poll as well.
		for {
			q.mu.Lock()
			ok := c.canDeliver()
			q.mu.Unlock()
			if ok {
				break
			}
			select {
			case <-sc.wake:
			case <-sc.stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
		m, err := r.Next(sc.stop)
		if err != nil {
			if !errors.Is(err, store.ErrStreamClosed) {
				slog.Error("cannot read stream", "queue", q.Name, "vhost", q.VHost.Name, "error", err)
			}
			return
		}
		if m == nil {
			return // stopped
		}
		msg := m.Message.Clone()
		if msg.Properties.Headers == nil {
			msg.Properties.Headers = model.Table{}
		}
		msg.Properties.Headers["x-stream-offset"] = int64(m.Offset)
		if spec := c.Stream; spec != nil && spec.Match != nil && !spec.Match(msg) {
			continue
		}
		q.mu.Lock()
		if !c.NoAck {
			c.InFlight++ // pre-settled deliveries (AMQP 1.0, STOMP auto) hold no credit
		}
		q.stats.Deliver++
		q.mu.Unlock()
		e := model.Entry{ID: q.VHost.broker.NextID(), Message: msg, Size: len(msg.Body), Enqueued: model.StampOf(time.Now())}
		if err := c.Sink.Deliver(c, e); err != nil {
			q.mu.Lock()
			if !c.NoAck && c.InFlight > 0 {
				c.InFlight--
			}
			q.mu.Unlock()
			return
		}
	}
}

// settle returns a delivery's credit to its consumer (ack, nack or reject:
// stream messages are never redelivered).
func (s *streamQueue) settle(c *Consumer) {
	if c == nil {
		return
	}
	s.q.mu.Lock()
	if c.InFlight > 0 {
		c.InFlight--
	}
	s.q.stats.Ack++
	s.q.mu.Unlock()
	s.kick(c)
}

func (s *streamQueue) kick(c *Consumer) {
	s.mu.Lock()
	sc := s.readers[c]
	s.mu.Unlock()
	if sc != nil {
		select {
		case sc.wake <- struct{}{}:
		default:
		}
	}
}

func (s *streamQueue) kickAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sc := range s.readers {
		select {
		case sc.wake <- struct{}{}:
		default:
		}
	}
}

// stopConsumer ends a consumer's reader.
func (s *streamQueue) stopConsumer(c *Consumer) {
	s.mu.Lock()
	sc := s.readers[c]
	delete(s.readers, c)
	s.mu.Unlock()
	if sc != nil {
		close(sc.stop)
	}
}

// close stops every reader and closes the log.
func (s *streamQueue) close() error {
	s.mu.Lock()
	readers := s.readers
	s.readers = make(map[*Consumer]*streamConsumer)
	s.mu.Unlock()
	for _, sc := range readers {
		close(sc.stop)
	}
	if s.rep != nil {
		s.rep.close(false)
	}
	err := s.log.Close()
	for _, sc := range readers {
		<-sc.done
	}
	return err
}

// count returns the number of retained messages.
func (s *streamQueue) count() int {
	_, _, n := s.log.Bounds()
	return int(n)
}

// StoreStreamOffset stores a consumer's offset in the stream, replicated to
// its replicas when it has them.
func (q *Queue) StoreStreamOffset(ref string, offset uint64) error {
	if q.stream == nil {
		return errf(CodeNotFound, "no stream '%s' in vhost '%s'", q.Name, q.VHost.Name)
	}
	if rep := q.stream.rep; rep != nil {
		rep.publish(&streamPub{offset: true, ref: ref, seq: offset})
		return nil
	}
	return q.stream.log.StoreOffset(ref, offset)
}

// IsStream reports whether the queue is a stream.
func (q *Queue) IsStream() bool { return q.stream != nil }

// StreamLog returns the log of a stream queue, or nil for other queues.
func (q *Queue) StreamLog() *store.StreamLog {
	if q.stream == nil {
		return nil
	}
	return q.stream.log
}

// PublishStream appends a message published over the stream protocol. A
// named publisher (ref not empty) is deduplicated: dup reports a message
// dropped because its sequence is not above the publisher's last one (done
// is then not called).
func (q *Queue) PublishStream(m *model.Message, filter, ref string, seq uint64, done func(), fail func()) (dup bool, err *Error) {
	if q.stream == nil {
		return false, errf(CodeNotFound, "no stream '%s' in vhost '%s'", q.Name, q.VHost.Name)
	}
	if rep := q.stream.rep; rep != nil {
		// Whether it is a duplicate is known once the entry commits; a
		// duplicate is confirmed as well, as RabbitMQ does.
		rep.publish(&streamPub{msg: m, filter: filter, ref: ref, seq: seq, done: func(out byte, err error) {
			switch {
			case err != nil || out == store.ItemRejected:
				if fail != nil {
					fail()
				}
			case done != nil:
				done()
			}
		}})
		return false, nil
	}
	dup, serr := q.stream.log.AppendFrom(m, filter, ref, seq, done)
	if serr != nil {
		return false, errf(CodeInternalError, "cannot write to stream: %v", serr)
	}
	if !dup {
		q.mu.Lock()
		q.stats.Publish++
		q.mu.Unlock()
	}
	return dup, nil
}
