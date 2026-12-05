package broker

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// DeliverySink is implemented by a protocol channel. It receives deliveries
// from a queue and decides whether the connection can accept another one.
type DeliverySink interface {
	CanDeliver(c *Consumer) bool
	Deliver(c *Consumer, e model.Entry) error
}

// Consumer is a subscription to a queue.
type Consumer struct {
	Tag       string
	Queue     *Queue
	NoAck     bool
	Exclusive bool
	Priority  int
	Prefetch  int
	InFlight  int
	Sink      DeliverySink
	Closed    bool
	Ready     atomic.Bool
}

func (c *Consumer) canDeliver() bool {
	if c.Closed || c.Sink == nil || !c.Ready.Load() {
		return false
	}
	if c.Prefetch > 0 && c.InFlight >= c.Prefetch {
		return false
	}
	return c.Sink.CanDeliver(c)
}

// QueueOptions are parsed from RabbitMQ-compatible queue arguments.
type QueueOptions struct {
	MessageTTL         time.Duration
	Expires            time.Duration
	MaxLength          int
	MaxLengthBytes     int64
	DeadLetterExchange string
	DeadLetterKey      string
	MaxPriority        int
	Overflow           string
	QueueType          string
	SingleActive       bool
	Lazy               bool
}

// Queue stores ready and unacknowledged entries.
type Queue struct {
	Name       string
	VHost      *VHost
	Durable    bool
	Exclusive  bool
	AutoDelete bool
	Args       model.Table
	Owner      string
	Opts       QueueOptions

	mu           sync.Mutex
	cond         *sync.Cond
	entries      []model.Entry
	head         int
	unacked      map[uint64]model.Entry
	consumers    []*Consumer
	rr           int
	closed       bool
	log          *store.QueueLog
	bytes        int64
	hadConsumers bool

	stats QueueStats
}

// QueueStats holds cheap counters used by the management API.
type QueueStats struct {
	Publish   uint64
	Deliver   uint64
	Ack       uint64
	Redeliver uint64
}

func randomQueueName() string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		return "amq.gen-" + base64.RawURLEncoding.EncodeToString([]byte(time.Now().String()))
	}
	return "amq.gen-" + base64.RawURLEncoding.EncodeToString(b)
}

func newQueue(v *VHost, name string, durable, exclusive, autoDelete bool, args model.Table, owner string) (*Queue, *Error) {
	if args == nil {
		args = model.Table{}
	}
	q := &Queue{
		Name: name, VHost: v, Durable: durable, Exclusive: exclusive,
		AutoDelete: autoDelete, Args: args, Owner: owner,
		Opts:    parseQueueOptions(args),
		unacked: make(map[uint64]model.Entry),
	}
	q.cond = sync.NewCond(&q.mu)
	if durable {
		log, entries, err := v.broker.store.OpenQueue(v.Name, name, v.broker.SyncWrites())
		if err != nil {
			return nil, errf(CodeInternalError, "cannot open queue log: %v", err)
		}
		q.log = log
		q.entries = entries
		for _, e := range entries {
			q.bytes += int64(len(e.Message.Body))
		}
	}
	go q.dispatchLoop()
	go q.expiryLoop()
	return q, nil
}

func parseQueueOptions(args model.Table) QueueOptions {
	o := QueueOptions{QueueType: "classic"}
	o.MessageTTL = time.Duration(intArg(args["x-message-ttl"])) * time.Millisecond
	o.Expires = time.Duration(intArg(args["x-expires"])) * time.Millisecond
	o.MaxLength = int(intArg(args["x-max-length"]))
	o.MaxLengthBytes = intArg(args["x-max-length-bytes"])
	o.DeadLetterExchange = strArg(args["x-dead-letter-exchange"])
	o.DeadLetterKey = strArg(args["x-dead-letter-routing-key"])
	o.MaxPriority = int(intArg(args["x-max-priority"]))
	o.Overflow = strArg(args["x-overflow"])
	o.QueueType = strArg(args["x-queue-type"])
	o.SingleActive = boolArg(args["x-single-active-consumer"])
	o.Lazy = strArg(args["x-queue-mode"]) == "lazy"
	if o.QueueType == "" {
		o.QueueType = "classic"
	}
	return o
}

func intArg(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case uint:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uint64:
		return int64(x)
	case float32:
		return int64(x)
	case float64:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case string:
		var n int64
		for _, r := range x {
			if r < '0' || r > '9' {
				return 0
			}
			n = n*10 + int64(r-'0')
		}
		return n
	}
	return 0
}

func strArg(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func boolArg(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int:
		return x != 0
	case int64:
		return x != 0
	}
	return false
}

// Enqueue appends a message and wakes the dispatcher. The caller must have set
// Message, and may leave Enqueued zero.
func (q *Queue) Enqueue(e model.Entry) *Error {
	now := time.Now()
	if e.Enqueued.IsZero() {
		e.Enqueued = now
	}
	if e.Expires.IsZero() {
		if q.Opts.MessageTTL > 0 {
			e.Expires = now.Add(q.Opts.MessageTTL)
		} else if exp := e.Message.Expiry(); !exp.IsZero() {
			e.Expires = exp
		}
	}

	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return errf(CodeNotFound, "queue %q is closed", q.Name)
	}
	if q.Durable && e.Message.Persistent() && q.log != nil {
		if err := q.log.Append(e); err != nil {
			q.mu.Unlock()
			return errf(CodeInternalError, "cannot persist message: %v", err)
		}
	}
	q.insertLocked(e)
	q.stats.Publish++
	q.bytes += int64(len(e.Message.Body))
	// Enforce max-length and max-length-bytes by dropping the oldest entries.
	var dropped []model.Entry
	for q.Opts.MaxLength > 0 && q.readyLenLocked() > q.Opts.MaxLength {
		dropped = append(dropped, q.popLocked())
	}
	for q.Opts.MaxLengthBytes > 0 && q.bytes > q.Opts.MaxLengthBytes && q.readyLenLocked() > 0 {
		dropped = append(dropped, q.popLocked())
	}
	q.cond.Signal()
	q.mu.Unlock()

	for _, d := range dropped {
		if q.log != nil {
			_ = q.log.Ack(d.ID)
		}
		q.deadLetter(d, "maxlen")
	}
	return nil
}

func (q *Queue) insertLocked(e model.Entry) {
	if q.Opts.MaxPriority > 0 {
		// Insert before the first entry with lower priority, preserving FIFO
		// order inside each priority class.
		p := int(e.Message.Properties.Priority)
		pos := q.readyLenLocked()
		for i := q.head; i < len(q.entries); i++ {
			if int(q.entries[i].Message.Properties.Priority) < p {
				pos = i - q.head
				break
			}
		}
		if pos == 0 {
			if q.head > 0 {
				q.head--
				q.entries[q.head] = e
			} else {
				q.entries = append([]model.Entry{e}, q.entries...)
			}
			return
		}
		abs := q.head + pos
		q.entries = append(q.entries, model.Entry{})
		copy(q.entries[abs+1:], q.entries[abs:])
		q.entries[abs] = e
		return
	}
	q.entries = append(q.entries, e)
}

// applyPolicyArgs merges policy-provided queue arguments into the effective
// queue options without changing the declared arguments used for redeclare
// equivalence checks.
func (q *Queue) applyPolicyArgs(def model.Table) {
	q.mu.Lock()
	defer q.mu.Unlock()
	merged := make(model.Table, len(q.Args)+len(def))
	for k, v := range q.Args {
		merged[k] = v
	}
	for k, v := range def {
		merged[k] = v
	}
	q.Opts = parseQueueOptions(merged)
	q.cond.Broadcast()
}

func (q *Queue) readyLenLocked() int { return len(q.entries) - q.head }

func (q *Queue) popLocked() model.Entry {
	e := q.entries[q.head]
	q.head++
	q.bytes -= int64(len(e.Message.Body))
	if q.head > 64 && q.head*2 >= len(q.entries) {
		q.entries = append([]model.Entry(nil), q.entries[q.head:]...)
		q.head = 0
	}
	return e
}

func (q *Queue) prependLocked(e model.Entry) {
	if q.head > 0 {
		q.head--
		q.entries[q.head] = e
		q.bytes += int64(len(e.Message.Body))
		return
	}
	q.entries = append([]model.Entry{e}, q.entries...)
	q.bytes += int64(len(e.Message.Body))
}

func (q *Queue) refreshLocked() {
	n := q.readyLenLocked()
	o := make([]model.Entry, n)
	copy(o, q.entries[q.head:])
	q.entries = o
	q.head = 0
}

// ready returns the number of messages available for delivery.
func (q *Queue) ready() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.readyLenLocked()
}

func (q *Queue) dispatchLoop() {
	for {
		q.mu.Lock()
		for !q.closed && (q.readyLenLocked() == 0 || q.pickConsumerLocked() == nil) {
			q.cond.Wait()
		}
		if q.closed {
			q.mu.Unlock()
			return
		}
		c := q.pickConsumerLocked()
		e := q.popLocked()
		if !e.Expires.IsZero() && time.Now().After(e.Expires) {
			q.mu.Unlock()
			q.deadLetter(e, "expired")
			continue
		}
		if !c.NoAck {
			c.InFlight++
			q.unacked[e.ID] = e
		}
		noAckLog := q.log
		q.stats.Deliver++
		if e.Redelivered {
			q.stats.Redeliver++
		}
		q.mu.Unlock()

		if err := c.Sink.Deliver(c, e); err != nil {
			q.mu.Lock()
			if !c.NoAck {
				delete(q.unacked, e.ID)
				if c.InFlight > 0 {
					c.InFlight--
				}
			}
			e.Redelivered = true
			q.prependLocked(e)
			q.cond.Signal()
			q.mu.Unlock()
			continue
		}
		if c.NoAck && noAckLog != nil {
			_ = noAckLog.Ack(e.ID)
		}
	}
}

func (q *Queue) pickConsumerLocked() *Consumer {
	if q.closed || len(q.consumers) == 0 {
		return nil
	}
	// An exclusive consumer owns the queue.
	for _, c := range q.consumers {
		if c.Exclusive && !c.Closed {
			if c.canDeliver() {
				return c
			}
			return nil
		}
	}
	if q.Opts.SingleActive {
		for _, c := range q.consumers {
			if !c.Closed {
				if c.canDeliver() {
					return c
				}
				return nil
			}
		}
	}
	bestPriority := -1 << 30
	for _, c := range q.consumers {
		if !c.Closed && c.canDeliver() && c.Priority > bestPriority {
			bestPriority = c.Priority
		}
	}
	if bestPriority == -1<<30 {
		return nil
	}
	n := len(q.consumers)
	for i := 0; i < n; i++ {
		idx := (q.rr + i) % n
		c := q.consumers[idx]
		if !c.Closed && c.Priority == bestPriority && c.canDeliver() {
			q.rr = (idx + 1) % n
			return c
		}
	}
	return nil
}

// Notify wakes the dispatcher, for example after prefetch or readiness changes.
func (q *Queue) Notify() {
	q.mu.Lock()
	q.cond.Broadcast()
	q.mu.Unlock()
}

// AddConsumer registers a consumer.
func (q *Queue) AddConsumer(c *Consumer) *Error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return errf(CodeNotFound, "queue %q is closed", q.Name)
	}
	for _, other := range q.consumers {
		if other.Tag == c.Tag {
			return errf(CodePreconditionFail, "consumer tag %q already in use", c.Tag)
		}
		if other.Exclusive && !other.Closed {
			return errf(CodeResourceLocked, "queue %q has an exclusive consumer", q.Name)
		}
		if c.Exclusive && !other.Closed {
			return errf(CodeResourceLocked, "queue %q already has consumers", q.Name)
		}
	}
	q.consumers = append(q.consumers, c)
	sort.SliceStable(q.consumers, func(i, j int) bool {
		return q.consumers[i].Priority > q.consumers[j].Priority
	})
	q.hadConsumers = true
	q.cond.Broadcast()
	return nil
}

// RemoveConsumer unregisters a consumer and optionally deletes an auto-delete
// queue after its last consumer goes away.
func (q *Queue) RemoveConsumer(c *Consumer) {
	q.mu.Lock()
	for i, other := range q.consumers {
		if other == c {
			q.consumers = append(q.consumers[:i], q.consumers[i+1:]...)
			break
		}
	}
	c.Closed = true
	q.cond.Broadcast()
	deleteNow := q.AutoDelete && q.hadConsumers && len(q.consumers) == 0 && !q.closed
	q.mu.Unlock()
	if deleteNow {
		q.VHost.deleteQueue(q.Name, false, false)
	}
}

// Ack acknowledges a delivery. c may be nil for basic.get.
func (q *Queue) Ack(c *Consumer, id uint64) bool {
	q.mu.Lock()
	e, ok := q.unacked[id]
	if !ok {
		q.mu.Unlock()
		return false
	}
	delete(q.unacked, id)
	if c != nil && c.InFlight > 0 {
		c.InFlight--
	}
	q.stats.Ack++
	q.cond.Broadcast()
	log := q.log
	q.mu.Unlock()
	if log != nil {
		_ = log.Ack(e.ID)
		q.maybeCompact()
	}
	return true
}

// Requeue returns an unacknowledged delivery to the head of the queue.
func (q *Queue) Requeue(c *Consumer, id uint64) bool {
	q.mu.Lock()
	e, ok := q.unacked[id]
	if !ok {
		q.mu.Unlock()
		return false
	}
	delete(q.unacked, id)
	if c != nil && c.InFlight > 0 {
		c.InFlight--
	}
	e.Redelivered = true
	q.prependLocked(e)
	q.stats.Redeliver++
	q.cond.Broadcast()
	q.mu.Unlock()
	return true
}

// Reject settles a delivery, either requeueing it or dead-lettering/dropping it.
func (q *Queue) Reject(c *Consumer, id uint64, requeue bool) bool {
	if requeue {
		return q.Requeue(c, id)
	}
	q.mu.Lock()
	e, ok := q.unacked[id]
	if !ok {
		q.mu.Unlock()
		return false
	}
	delete(q.unacked, id)
	if c != nil && c.InFlight > 0 {
		c.InFlight--
	}
	q.stats.Ack++
	q.cond.Broadcast()
	log := q.log
	q.mu.Unlock()
	if log != nil {
		_ = log.Ack(e.ID)
		q.maybeCompact()
	}
	q.deadLetter(e, "rejected")
	return true
}

// Get pops one ready message. When noAck is false the caller must settle it.
func (q *Queue) Get(noAck bool) (model.Entry, int, bool) {
	var expired []model.Entry
	var noAckID uint64
	var noAckLog *store.QueueLog
	q.mu.Lock()
	for q.readyLenLocked() > 0 {
		e := q.popLocked()
		if !e.Expires.IsZero() && time.Now().After(e.Expires) {
			expired = append(expired, e)
			continue
		}
		if !noAck {
			q.unacked[e.ID] = e
		} else if q.log != nil {
			noAckID = e.ID
			noAckLog = q.log
		}
		q.stats.Deliver++
		if e.Redelivered {
			q.stats.Redeliver++
		}
		n := q.readyLenLocked()
		q.mu.Unlock()
		for _, x := range expired {
			q.deadLetter(x, "expired")
		}
		if noAckID != 0 && noAckLog != nil {
			_ = noAckLog.Ack(noAckID)
		}
		return e, n, true
	}
	q.mu.Unlock()
	for _, x := range expired {
		q.deadLetter(x, "expired")
	}
	return model.Entry{}, 0, false
}

// GetForManagement removes one message, optionally putting it back at the head.
// It is used by the management API's get-messages operation.
func (q *Queue) GetForManagement(requeue bool) (model.Entry, bool) {
	q.mu.Lock()
	if q.readyLenLocked() == 0 {
		q.mu.Unlock()
		return model.Entry{}, false
	}
	e := q.popLocked()
	if requeue {
		q.prependLocked(e)
		q.mu.Unlock()
		return e, true
	}
	q.mu.Unlock()
	if q.log != nil {
		_ = q.log.Ack(e.ID)
	}
	return e, true
}

// Purge removes ready messages, keeping unacknowledged ones recoverable.
func (q *Queue) Purge() int {
	q.mu.Lock()
	n := q.readyLenLocked()
	unacked := make([]model.Entry, 0, len(q.unacked))
	for _, e := range q.unacked {
		unacked = append(unacked, e)
	}
	q.entries = nil
	q.head = 0
	q.bytes = 0
	if q.log != nil {
		if err := q.log.Purge(); err == nil {
			for _, e := range unacked {
				_ = q.log.Append(e)
			}
		}
	}
	q.cond.Broadcast()
	q.mu.Unlock()
	return n
}

func (q *Queue) maybeCompact() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.log == nil {
		return
	}
	live := q.readyLenLocked() + len(q.unacked)
	if live == 0 {
		return
	}
	acked := q.log.Acknowledged()
	if acked < 1000 || acked < live {
		return
	}
	entries := make([]model.Entry, 0, live)
	entries = append(entries, q.entries[q.head:]...)
	for _, e := range q.unacked {
		entries = append(entries, e)
	}
	_ = q.log.Compact(entries)
}

// Close stops the queue and releases its log.
func (q *Queue) Close() error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil
	}
	q.closed = true
	q.cond.Broadcast()
	consumers := make([]*Consumer, len(q.consumers))
	copy(consumers, q.consumers)
	log := q.log
	q.log = nil
	q.mu.Unlock()
	for _, c := range consumers {
		if n, ok := c.Sink.(interface{ ConsumerCancelled(*Consumer, string) }); ok {
			n.ConsumerCancelled(c, c.Tag)
		}
	}
	if log != nil {
		return log.Close()
	}
	return nil
}

// Closed reports whether the queue has been closed.
func (q *Queue) Closed() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed
}

func (q *Queue) deadLetter(e model.Entry, reason string) {
	q.mu.Lock()
	dlx := q.Opts.DeadLetterExchange
	dlxKey := q.Opts.DeadLetterKey
	q.mu.Unlock()
	if dlx == "" {
		return
	}
	msg := e.Message.Clone()
	if msg.Properties.Headers == nil {
		msg.Properties.Headers = model.Table{}
	}
	key := dlxKey
	if key == "" {
		key = e.Message.RoutingKey
	}
	deaths, _ := msg.Properties.Headers["x-death"].([]any)
	death := model.Table{
		"count":        int64(1),
		"reason":       reason,
		"queue":        q.Name,
		"exchange":     e.Message.Exchange,
		"routing-keys": []any{e.Message.RoutingKey},
		"time":         time.Now().UTC(),
	}
	deaths = append([]any{death}, deaths...)
	msg.Properties.Headers["x-death"] = deaths
	q.VHost.Publish(dlx, key, msg)
}

func (q *Queue) expiryLoop() {
	q.mu.Lock()
	expires := q.Opts.Expires
	q.mu.Unlock()
	if expires <= 0 {
		return
	}
	// x-expires deletes a queue that has been unused (no consumers, no gets)
	// for the configured period. A coarse timer is sufficient and cheap.
	period := expires / 2
	if period < time.Second {
		period = time.Second
	}
	t := time.NewTicker(period)
	defer t.Stop()
	for range t.C {
		q.mu.Lock()
		unused := len(q.consumers) == 0 && len(q.unacked) == 0 && q.readyLenLocked() == 0
		closed := q.closed
		q.mu.Unlock()
		if closed {
			return
		}
		if unused {
			q.VHost.deleteQueue(q.Name, false, false)
			return
		}
	}
}

// Options returns a copy of the effective queue options.
func (q *Queue) Options() QueueOptions {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.Opts
}

// Stats returns a snapshot of queue counters.
func (q *Queue) Stats() QueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.stats
}

// Depth returns ready and unacknowledged message counts.
func (q *Queue) Depth() (ready, unacked int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.readyLenLocked(), len(q.unacked)
}

// Consumers returns a copy of the consumer list.
func (q *Queue) Consumers() []*Consumer {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]*Consumer, len(q.consumers))
	copy(out, q.consumers)
	return out
}

// HasConsumers reports whether any consumer is registered.
func (q *Queue) HasConsumers() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.consumers) > 0
}
