package broker

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"slices"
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
	// Stream is the x-stream-offset and filter of a stream queue consumer.
	Stream *StreamSpec
	Ready  atomic.Bool
	// Timeout is the consumer's x-consumer-timeout argument, if HasTimeout.
	Timeout    time.Duration
	HasTimeout bool
	// TimedOut is set (under the queue lock) once a delivery timed out: the
	// consumer stays registered, as in RabbitMQ, but gets no more messages
	// until the client cancels it.
	TimedOut bool
}

func (c *Consumer) canDeliver() bool {
	if c.Closed || c.TimedOut || c.Sink == nil || !c.Ready.Load() {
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
	HasMessageTTL      bool
	Expires            time.Duration
	MaxLength          int
	MaxLengthBytes     int64
	HasDeadLetter      bool
	DeadLetterExchange string
	DeadLetterKey      string
	MaxPriority        int
	Overflow           string
	QueueType          string
	SingleActive       bool
	Lazy               bool
	// ConsumerTimeout is x-consumer-timeout (argument or policy).
	ConsumerTimeout    time.Duration
	HasConsumerTimeout bool
	// DeliveryLimit is a quorum queue's delivery limit: how many failed
	// returns a message survives before it is dead-lettered or dropped
	// (-1: unlimited).
	DeliveryLimit int
	// Stream retention and layout: x-max-age, x-stream-max-segment-size-bytes
	// and x-stream-filter-size-bytes (MaxLengthBytes also applies).
	MaxAge             time.Duration
	StreamSegmentBytes int64
	StreamFilterBytes  int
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
	// Kind is the type shown for queues a protocol plugin declares with a
	// type of its own (rabbit_mqtt_qos0_queue); empty means Opts.QueueType.
	Kind string
	// Home is the node the queue lives on in a cluster.
	Home string
	// Inc tells apart the incarnations of a queue name in a cluster, whose
	// message stores must not mix.
	Inc string
	// remote is set when the queue is the stand-in of one Home holds.
	remote *remoteQueue
	// qq is set on the front of a replicated quorum queue, and qrep on the
	// engine its leader runs, whose changes it replicates.
	qq   *quorum
	qrep *quorum
	// softLimit, when positive, drops the oldest ready messages beyond it:
	// RabbitMQ's MQTT QoS 0 queue drops messages for a client that does not
	// keep up (mqtt.mailbox_soft_limit).
	softLimit int

	mu   sync.Mutex
	cond *sync.Cond
	// levels holds the ready entries, one FIFO per priority (a single one
	// for a queue without x-max-priority), like rabbit_priority_queue.
	levels []fifo
	readyN int
	// replicatedStream is set for a stream with replicas, whether or not
	// this node is one (see streamGroup).
	replicatedStream bool
	// stream is set for a stream queue: messages go to its log instead.
	stream    *streamQueue
	unacked   map[uint64]model.Entry
	consumers []*Consumer
	rr        int
	closed    bool
	log       *store.QueueLog
	tempLog   bool // log only pages messages out of memory (non-durable queue)
	bytes     int64
	// Ready messages kept in memory and paged out to the message store.
	resident      int
	residentBytes int64
	paged         int
	pagedBytes    int64
	hadConsumers  bool

	// expTimer fires when the entry at the head of the queue expires, so
	// messages are expired and dead-lettered even without consumers.
	expTimer *time.Timer
	expAt    time.Time
	// idleTimer implements x-expires: it deletes the queue once it has been
	// unused (no consumers, no basic.get, no redeclaration) for the period.
	idleTimer *time.Timer
	lastUsed  time.Time

	stats  QueueStats
	policy string
	// opPolicy is the operator policy applied, and policyDef the effective
	// definition of both policies (as the management API shows it).
	opPolicy  string
	policyDef model.Table

	// Consumer timeouts (quorum queues): the deadline of each tracked
	// unacknowledged delivery and a timer for the earliest one.
	deadlines map[uint64]deliveryDeadline
	ctTimer   *time.Timer
	ctAt      time.Time
}

type deliveryDeadline struct {
	c  *Consumer // nil for basic.get
	at time.Time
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
	return newQueueInc(v, name, "", durable, exclusive, autoDelete, args, owner)
}

// storeName is the name the queue's messages are stored under.
func (q *Queue) storeName() string {
	if q.Inc == "" {
		return q.Name
	}
	return q.Name + "\x00" + q.Inc
}

func newQueueInc(v *VHost, name, inc string, durable, exclusive, autoDelete bool, args model.Table, owner string) (*Queue, *Error) {
	if args == nil {
		args = model.Table{}
	}
	q := &Queue{
		Name: name, VHost: v, Durable: durable, Exclusive: exclusive, Inc: inc,
		AutoDelete: autoDelete, Args: args, Owner: owner,
		Opts:    parseQueueOptions(args),
		unacked: make(map[uint64]model.Entry),
	}
	q.cond = sync.NewCond(&q.mu)
	q.levels = make([]fifo, max(q.Opts.MaxPriority, 0)+1)
	if q.Opts.QueueType == "stream" {
		st, err := openStream(q)
		if err != nil {
			return nil, errf(CodeInternalError, "cannot open stream: %v", err)
		}
		q.stream = st
		q.mu.Lock()
		q.lastUsed = time.Now()
		q.mu.Unlock()
		return q, nil
	}
	if durable {
		log, entries, err := v.broker.store.OpenQueue(v.Name, q.storeName(), v.broker.SyncWrites(), pageWindow)
		if err != nil {
			return nil, errf(CodeInternalError, "cannot open queue log: %v", err)
		}
		q.log = log
		for _, e := range entries {
			q.insertLocked(e)
			q.bytes += int64(e.Size)
			if e.Message != nil {
				q.resident++
				q.residentBytes += int64(e.Size)
			} else {
				q.paged++
				q.pagedBytes += int64(e.Size)
			}
		}
	}
	q.mu.Lock()
	q.lastUsed = time.Now()
	q.armIdleLocked()
	q.scheduleExpiryLocked()
	q.mu.Unlock()
	go q.dispatchLoop()
	return q, nil
}

func parseQueueOptions(args model.Table) QueueOptions {
	o := QueueOptions{QueueType: "classic"}
	if v, ok := args["x-message-ttl"]; ok && intArg(v) >= 0 {
		o.HasMessageTTL = true
		o.MessageTTL = time.Duration(intArg(v)) * time.Millisecond
	}
	o.Expires = time.Duration(intArg(args["x-expires"])) * time.Millisecond
	o.MaxLength = int(intArg(args["x-max-length"]))
	o.MaxLengthBytes = intArg(args["x-max-length-bytes"])
	if v, ok := args["x-dead-letter-exchange"]; ok {
		if name, isStr := v.(string); isStr {
			// An empty name is valid and means the default exchange.
			o.HasDeadLetter = true
			o.DeadLetterExchange = name
		}
	}
	o.DeadLetterKey = strArg(args["x-dead-letter-routing-key"])
	o.MaxPriority = int(intArg(args["x-max-priority"]))
	o.Overflow = strArg(args["x-overflow"])
	o.QueueType = strArg(args["x-queue-type"])
	o.SingleActive = boolArg(args["x-single-active-consumer"])
	o.Lazy = strArg(args["x-queue-mode"]) == "lazy"
	if v, ok := args["x-consumer-timeout"]; ok {
		if n, isInt := wholeNumber(v); isInt && n >= 0 {
			o.ConsumerTimeout, o.HasConsumerTimeout = time.Duration(n)*time.Millisecond, true
		}
	}
	if o.QueueType == "" {
		o.QueueType = "classic"
	}
	if s, ok := args["x-max-age"].(string); ok {
		o.MaxAge, _ = parseMaxAge(s)
	}
	o.StreamSegmentBytes = intArg(args["x-stream-max-segment-size-bytes"])
	o.StreamFilterBytes = int(intArg(args["x-stream-filter-size-bytes"]))
	o.DeliveryLimit = -1
	if o.QueueType == "quorum" {
		// RabbitMQ 4 defaults to 20; a negative limit means unlimited and a
		// value that is not an integer is ignored.
		o.DeliveryLimit = defaultDeliveryLimit
		if n, ok := wholeNumber(args["x-delivery-limit"]); ok {
			o.DeliveryLimit = int(max(n, -1))
		}
	}
	switch o.Overflow {
	case "reject-publish", "reject-publish-dlx":
	default:
		o.Overflow = "drop-head"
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
// Message, and may leave Enqueued zero. A message refused by a reject-publish
// overflow policy is reported as an error with CodePreconditionFail; use
// Offer to distinguish a refusal from a failure.
func (q *Queue) Enqueue(e model.Entry) *Error {
	ok, err := q.Offer(e)
	if err != nil {
		return err
	}
	if !ok {
		return errf(CodePreconditionFail, "queue %q is full", q.Name)
	}
	return nil
}

// Offer appends a message unless the queue's overflow behaviour refuses it.
// It returns false, without an error, when the message was rejected because
// the queue is full and x-overflow is reject-publish or reject-publish-dlx.
func (q *Queue) Offer(e model.Entry) (bool, *Error) { return q.offer(e, nil) }

// offer is Offer for a publish that tracks durability: a persisted copy adds
// itself to d and releases it once it is on disk.
func (q *Queue) offer(e model.Entry, d *durability) (bool, *Error) {
	if q.qq != nil {
		return q.qq.offer(e, d)
	}
	if q.remote != nil {
		return q.remote.offer(q, e, d)
	}
	if q.stream != nil {
		return q.stream.append(e, d)
	}
	if e.Enqueued.IsZero() {
		e.Enqueued = model.StampOf(time.Now())
	}

	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return false, errf(CodeNotFound, "queue %q is closed", q.Name)
	}
	if e.Expires.IsZero() {
		// The effective TTL is the lower of the queue TTL and the per-message
		// expiration. A zero TTL is represented by Expires == Enqueued.
		ttl, has := e.Message.TTL()
		if q.Opts.HasMessageTTL && (!has || q.Opts.MessageTTL < ttl) {
			ttl, has = q.Opts.MessageTTL, true
		}
		if has {
			e.Expires = e.Enqueued.Add(ttl)
		}
	}
	size := int64(len(e.Message.Body))
	e.Size = int(size)
	e.Priority = e.Message.Properties.Priority
	if q.Opts.Overflow != "drop-head" && q.fullLocked(size) {
		dlx := q.Opts.Overflow == "reject-publish-dlx"
		q.mu.Unlock()
		if dlx {
			q.deadLetter(e, "maxlen")
		}
		return false, nil
	}
	if q.qrep != nil {
		// The message enters the queue once its enqueue is committed.
		q.mu.Unlock()
		q.qrep.enqueue(e, d)
		return true, nil
	}
	if q.Durable && e.Message.Persistent() && q.log != nil {
		var done func()
		if d != nil {
			d.add()
			done = d.release
		}
		loc, err := q.log.Append(e, done)
		if err != nil {
			q.mu.Unlock()
			if d != nil {
				d.release()
			}
			return false, errf(CodeInternalError, "cannot persist message: %v", err)
		}
		e.Loc = loc
	}
	dropped := q.enqueueLocked(e)
	q.scheduleExpiryLocked()
	q.cond.Signal()
	q.mu.Unlock()

	q.discard(dropped, "maxlen")
	return true, nil
}

// insertCommitted adds a message whose enqueue a quorum queue's group
// committed to its leader's engine.
func (q *Queue) insertCommitted(e model.Entry) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	dropped := q.enqueueLocked(e)
	q.scheduleExpiryLocked()
	q.cond.Signal()
	q.mu.Unlock()
	q.discard(dropped, "maxlen")
}

// enqueueLocked adds an entry and returns those its arrival pushes out.
func (q *Queue) enqueueLocked(e model.Entry) []model.Entry {
	size := int64(e.Size)
	if q.shouldPageLocked(size) {
		q.pageOutLocked(&e)
	} else {
		q.resident++
		q.residentBytes += size
	}
	q.insertLocked(e)
	q.stats.Publish++
	q.bytes += size
	// drop-head: enforce max-length and max-length-bytes by dropping the
	// oldest ready entries.
	var dropped []model.Entry
	if q.Opts.Overflow == "drop-head" {
		for q.Opts.MaxLength > 0 && q.readyLenLocked() > q.Opts.MaxLength && q.headReadyLocked() {
			dropped = append(dropped, q.popLocked())
		}
		for q.Opts.MaxLengthBytes > 0 && q.bytes > q.Opts.MaxLengthBytes && q.headReadyLocked() {
			dropped = append(dropped, q.popLocked())
		}
	}
	for q.softLimit > 0 && q.readyLenLocked() > q.softLimit && q.headReadyLocked() {
		dropped = append(dropped, q.popLocked())
	}
	return dropped
}

// forget releases what keeps an entry that left the queue: its record in
// the message store, or its place in a quorum queue's replicated state.
func (q *Queue) forget(log *store.QueueLog, e model.Entry) {
	if log != nil {
		log.Ack(e.Loc)
	}
	if q.qrep != nil {
		q.qrep.settle(e.ID)
	}
}

// fullLocked reports whether accepting a message of the given size would
// exceed max-length or max-length-bytes.
func (q *Queue) fullLocked(size int64) bool {
	if q.Opts.MaxLength > 0 && q.readyLenLocked() >= q.Opts.MaxLength {
		return true
	}
	if q.Opts.MaxLengthBytes > 0 && q.bytes+size > q.Opts.MaxLengthBytes {
		return true
	}
	return false
}

// discard forgets entries that left the queue without being delivered and
// dead-letters them with the given reason.
func (q *Queue) discard(entries []model.Entry, reason string) {
	if len(entries) == 0 {
		return
	}
	q.mu.Lock()
	log := q.log
	q.mu.Unlock()
	for _, e := range entries {
		q.forget(log, e)
		q.deadLetter(e, reason)
	}
}

// zeroTTL reports whether an entry was published with a TTL of zero: it may
// only be delivered to a consumer that can take it immediately.
func zeroTTL(e model.Entry) bool {
	return !e.Expires.IsZero() && e.Expires.Equal(e.Enqueued)
}

func expired(e model.Entry, now time.Time) bool {
	return !e.Expires.IsZero() && model.StampOf(now) >= e.Expires
}

// scheduleExpiryLocked arms the head-expiry timer for the entry at the head
// of the queue. Like RabbitMQ, only the head is examined: an entry behind a
// longer-lived one expires when it reaches the head.
func (q *Queue) scheduleExpiryLocked() {
	if q.closed || q.readyLenLocked() == 0 {
		return
	}
	at := q.headLevelLocked().front().Expires.Time()
	if at.IsZero() || at.Equal(q.expAt) {
		return
	}
	if !q.expAt.IsZero() && q.expAt.Before(at) {
		// An earlier timer is armed; it reschedules when it fires.
		return
	}
	q.expAt = at
	d := time.Until(at)
	if d < 0 {
		d = 0
	}
	if q.expTimer == nil {
		q.expTimer = time.AfterFunc(d, q.expireHead)
	} else {
		q.expTimer.Reset(d)
	}
}

func (q *Queue) expireHead() {
	now := time.Now()
	q.mu.Lock()
	q.expAt = time.Time{}
	if q.closed {
		q.mu.Unlock()
		return
	}
	var out []model.Entry
	consumerReady := q.hasReadyConsumerLocked()
	retry := false
	for q.headReadyLocked() {
		h := *q.headLevelLocked().front()
		if !expired(h, now) {
			break
		}
		if zeroTTL(h) && consumerReady {
			// The dispatcher is about to deliver it.
			retry = true
			break
		}
		out = append(out, q.popLocked())
	}
	if retry {
		q.expAt = now.Add(10 * time.Millisecond)
		q.expTimer.Reset(10 * time.Millisecond)
	} else {
		q.scheduleExpiryLocked()
	}
	q.mu.Unlock()
	q.discard(out, "expired")
}

func (q *Queue) hasReadyConsumerLocked() bool {
	for _, c := range q.consumers {
		if !c.Closed && c.canDeliver() {
			return true
		}
	}
	return false
}

// Touch records use of the queue for x-expires, for example a redeclaration.
func (q *Queue) Touch() {
	if q.qq != nil {
		if e := q.qq.engineQueue(); e != nil {
			e.Touch()
		}
		return
	}
	q.mu.Lock()
	q.touchLocked()
	q.mu.Unlock()
}

func (q *Queue) touchLocked() {
	q.lastUsed = time.Now()
	q.armIdleLocked()
}

func (q *Queue) armIdleLocked() {
	if q.closed || q.Opts.Expires <= 0 || q.remote != nil || q.qq != nil {
		if q.idleTimer != nil {
			q.idleTimer.Stop()
		}
		return
	}
	d := time.Until(q.lastUsed.Add(q.Opts.Expires))
	if d < 0 {
		d = 0
	}
	if q.idleTimer == nil {
		q.idleTimer = time.AfterFunc(d, q.checkIdle)
	} else {
		q.idleTimer.Reset(d)
	}
}

func (q *Queue) checkIdle() {
	q.mu.Lock()
	if q.closed || q.Opts.Expires <= 0 || len(q.consumers) > 0 {
		// A consumer keeps the queue in use; RemoveConsumer re-arms the timer.
		q.mu.Unlock()
		return
	}
	if time.Since(q.lastUsed) < q.Opts.Expires {
		q.armIdleLocked()
		q.mu.Unlock()
		return
	}
	q.mu.Unlock()
	_ = q.VHost.deleteQueue(InternalActor, q.Name, false, false)
}

// insertLocked appends an entry to the FIFO of its priority.
func (q *Queue) insertLocked(e model.Entry) {
	q.levels[q.levelOf(e)].push(e)
	q.readyN++
}

// levelOf returns the effective priority of an entry: priorities above
// x-max-priority are treated as the maximum. A paged-out entry keeps its
// priority in the entry itself.
func (q *Queue) levelOf(e model.Entry) int {
	p := int(e.Priority)
	if e.Message != nil {
		p = int(e.Message.Properties.Priority)
	}
	return min(p, len(q.levels)-1)
}

// headLevelLocked returns the FIFO of the highest priority holding a ready
// entry, or nil when the queue is empty.
func (q *Queue) headLevelLocked() *fifo {
	for i := len(q.levels) - 1; i >= 0; i-- {
		if q.levels[i].len() > 0 {
			return &q.levels[i]
		}
	}
	return nil
}

// eachReadyLocked calls fn for every ready entry.
func (q *Queue) eachReadyLocked(fn func(e *model.Entry)) {
	for i := len(q.levels) - 1; i >= 0; i-- {
		r := q.levels[i].ready()
		for k := range r {
			fn(&r[k])
		}
	}
}

// applyPolicyArgs merges policy-provided queue arguments into the effective
// queue options without changing the declared arguments used for redeclare
// equivalence checks.
func (q *Queue) applyPolicyArgs(ap appliedPolicies) {
	if q.qq != nil {
		if e := q.qq.engineQueue(); e != nil {
			e.applyPolicyArgs(ap)
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.policy, q.opPolicy, q.policyDef = ap.user, ap.operator, ap.effective
	q.Opts = parseQueueOptions(mergeOperatorArgs(mergePolicyArgs(q.Args, ap.userArgs), ap.operatorArgs))
	if q.stream != nil {
		q.stream.log.SetRetention(streamRetention(q.Opts))
	}
	q.armIdleLocked()
	q.scheduleExpiryLocked()
	q.cond.Broadcast()
}

// minPolicyKeys are resolved like RabbitMQ: when both the queue argument and
// the policy set a limit, the lower value wins. For every other key the queue
// argument takes precedence over the policy.
var minPolicyKeys = map[string]bool{
	"x-message-ttl":      true,
	"x-expires":          true,
	"x-max-length":       true,
	"x-max-length-bytes": true,
	"x-consumer-timeout": true,
}

func mergePolicyArgs(args, def model.Table) model.Table {
	merged := make(model.Table, len(args)+len(def))
	for k, v := range def {
		merged[k] = v
	}
	for k, v := range args {
		if pv, ok := def[k]; ok && minPolicyKeys[k] && intArg(pv) < intArg(v) {
			continue
		}
		merged[k] = v
	}
	if limit, ok := deliveryLimit(args["x-delivery-limit"], def["x-delivery-limit"]); ok {
		merged["x-delivery-limit"] = limit
	}
	return merged
}

// mergeOperatorArgs applies an operator policy over the queue's arguments and
// user policy, like RabbitMQ: for limits the lower value wins, and for
// overflow the operator policy does.
func mergeOperatorArgs(merged, op model.Table) model.Table {
	for k, ov := range op {
		cur, ok := merged[k]
		switch {
		case k == "x-delivery-limit":
			if limit, set := deliveryLimit(cur, ov); set {
				merged[k] = limit
			}
		case minPolicyKeys[k] && ok && intArg(cur) <= intArg(ov):
		default:
			merged[k] = ov
		}
	}
	return merged
}

// defaultDeliveryLimit is RabbitMQ 4's quorum queue delivery limit.
const defaultDeliveryLimit = 20

// deliveryLimit resolves the queue argument and the policy value like
// RabbitMQ 4.3: the lower non-negative one wins, negative values mean
// unlimited, and values that are not integers are ignored.
func deliveryLimit(arg, policy any) (int64, bool) {
	a, aok := wholeNumber(arg)
	p, pok := wholeNumber(policy)
	switch {
	case aok && pok && a >= 0 && p >= 0:
		return min(a, p), true
	case aok && a >= 0:
		return a, true
	case pok && p >= 0:
		return p, true
	case aok || pok:
		return -1, true
	}
	return 0, false
}

func (q *Queue) readyLenLocked() int { return q.readyN }

// popLocked removes the head entry. The caller must have checked
// headReadyLocked, so the head is in memory.
func (q *Queue) popLocked() model.Entry {
	e := q.headLevelLocked().pop()
	q.readyN--
	q.bytes -= int64(e.Size)
	q.resident--
	q.residentBytes -= int64(e.Size)
	return e
}

// prependLocked puts an entry (always in memory: it was delivered) back at
// the head of its priority.
func (q *Queue) prependLocked(e model.Entry) {
	q.bytes += int64(e.Size)
	q.resident++
	q.residentBytes += int64(e.Size)
	q.levels[q.levelOf(e)].pushFront(e)
	q.readyN++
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
		// Pick the consumer once: whether a consumer can take a delivery
		// changes outside the queue lock (its connection's backlog, channel
		// flow), and each pick advances the round-robin.
		var c *Consumer
		for !q.closed {
			if q.readyLenLocked() > 0 {
				if c = q.pickConsumerLocked(); c != nil {
					break
				}
			}
			q.cond.Wait()
		}
		if q.closed {
			q.mu.Unlock()
			return
		}
		if !q.headReadyLocked() {
			q.mu.Unlock()
			continue
		}
		e := q.popLocked()
		q.scheduleExpiryLocked()
		// A consumer is ready, so a zero-TTL message can still be delivered.
		if expired(e, time.Now()) && !zeroTTL(e) {
			q.mu.Unlock()
			q.discard([]model.Entry{e}, "expired")
			continue
		}
		if !c.NoAck {
			c.InFlight++
			q.unacked[e.ID] = e
			q.trackDeadlineLocked(e.ID, c)
		}
		noAckLog := q.log
		q.stats.Deliver++
		if e.Redelivered {
			q.stats.Redeliver++
		}
		q.mu.Unlock()

		if err := c.Sink.Deliver(c, deliveryView(e)); err != nil {
			q.mu.Lock()
			if !c.NoAck {
				delete(q.unacked, e.ID)
				delete(q.deadlines, e.ID)
				if c.InFlight > 0 {
					c.InFlight--
				}
			}
			e.Redelivered = true
			q.prependLocked(e)
			q.scheduleExpiryLocked()
			q.cond.Signal()
			q.mu.Unlock()
			continue
		}
		if c.NoAck {
			q.forget(noAckLog, e)
		} else if q.qrep != nil {
			q.qrep.delivered(e.ID)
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
	if q.qq != nil {
		for _, t := range q.qq.targets() {
			t.Notify()
		}
		return
	}
	if q.remote != nil {
		q.mu.Lock()
		proxies := make([]*proxy, 0, len(q.remote.proxies))
		for _, p := range q.remote.proxies {
			proxies = append(proxies, p)
		}
		q.mu.Unlock()
		for _, p := range proxies {
			p.flush()
		}
		return
	}
	if q.stream != nil {
		q.stream.kickAll()
		return
	}
	q.mu.Lock()
	q.cond.Broadcast()
	q.mu.Unlock()
}

// AddConsumer registers a consumer.
func (q *Queue) AddConsumer(c *Consumer) *Error {
	if q.qq != nil {
		return q.qq.addConsumer(c)
	}
	if q.remote != nil {
		return q.remote.addConsumer(q, c)
	}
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
	q.touchLocked()
	q.cond.Broadcast()
	if q.stream != nil {
		q.stream.start(c)
	}
	return nil
}

// RemoveConsumer unregisters a consumer and optionally deletes an auto-delete
// queue after its last consumer goes away.
func (q *Queue) RemoveConsumer(c *Consumer) {
	if q.qq != nil {
		q.qq.removeConsumer(c)
		return
	}
	if q.remote != nil {
		q.remote.removeConsumer(q, c)
		return
	}
	q.mu.Lock()
	for i, other := range q.consumers {
		if other == c {
			q.consumers = append(q.consumers[:i], q.consumers[i+1:]...)
			break
		}
	}
	c.Closed = true
	q.touchLocked()
	q.cond.Broadcast()
	deleteNow := q.AutoDelete && q.hadConsumers && len(q.consumers) == 0 && !q.closed
	q.mu.Unlock()
	if q.stream != nil {
		q.stream.stopConsumer(c)
	}
	if deleteNow {
		q.VHost.deleteQueue(InternalActor, q.Name, false, false)
	}
}

// Ack acknowledges a delivery. c may be nil for basic.get.
func (q *Queue) Ack(c *Consumer, id uint64) bool {
	if q.qq != nil {
		if t := q.qq.targetOf(c); t != nil {
			return t.Ack(c, id)
		}
		return false
	}
	if q.remote != nil {
		return q.remote.settle(q, c, settleAck, id)
	}
	if q.stream != nil {
		q.stream.settle(c)
		return true
	}
	q.mu.Lock()
	e, ok := q.unacked[id]
	if !ok {
		q.mu.Unlock()
		return false
	}
	delete(q.unacked, id)
	delete(q.deadlines, id)
	if c != nil && c.InFlight > 0 {
		c.InFlight--
	}
	q.stats.Ack++
	q.cond.Broadcast()
	log := q.log
	q.mu.Unlock()
	q.forget(log, e)
	return true
}

// Requeue returns an unacknowledged delivery to the head of the queue
// because its consumer failed to process it (the channel or connection
// closed): for a quorum queue the return counts against the delivery limit.
func (q *Queue) Requeue(c *Consumer, id uint64) bool { return q.giveBack(c, id, true) }

// Release returns an unacknowledged delivery to the head of the queue
// without counting it as failed (basic.nack, basic.recover), as RabbitMQ 4.3
// quorum queues do.
func (q *Queue) Release(c *Consumer, id uint64) bool { return q.giveBack(c, id, false) }

func (q *Queue) giveBack(c *Consumer, id uint64, failed bool) bool {
	if q.qq != nil {
		if t := q.qq.targetOf(c); t != nil {
			return t.giveBack(c, id, failed)
		}
		return false
	}
	if q.remote != nil {
		if failed {
			return q.remote.settle(q, c, settleRequeue, id)
		}
		return q.remote.settle(q, c, settleRelease, id)
	}
	if q.stream != nil {
		q.stream.settle(c)
		return true
	}
	q.mu.Lock()
	e, ok := q.unacked[id]
	if !ok {
		q.mu.Unlock()
		return false
	}
	delete(q.unacked, id)
	delete(q.deadlines, id)
	if c != nil && c.InFlight > 0 {
		c.InFlight--
	}
	if q.Opts.QueueType == "quorum" {
		e.Acquired++
		if failed {
			e.Failed++
		}
		if limit := q.Opts.DeliveryLimit; failed && limit >= 0 && int(e.Failed) > limit {
			q.stats.Ack++
			q.cond.Broadcast()
			log := q.log
			q.mu.Unlock()
			q.forget(log, e)
			q.deadLetter(e, "delivery_limit")
			return true
		}
	}
	e.Redelivered = true
	q.prependLocked(e)
	q.scheduleExpiryLocked()
	q.stats.Redeliver++
	q.cond.Broadcast()
	q.mu.Unlock()
	if q.qrep != nil {
		q.qrep.returned(e.ID, e.Acquired, e.Failed)
	}
	return true
}

// deliveryView returns the entry as it is delivered: a quorum queue message
// that came back carries x-acquired-count and, after failed returns,
// x-delivery-count, as in RabbitMQ 4. The stored message is not modified.
func deliveryView(e model.Entry) model.Entry {
	if e.Acquired == 0 || e.Message == nil {
		return e
	}
	m := e.Message.Clone()
	if m.Properties.Headers == nil {
		m.Properties.Headers = model.Table{}
	}
	m.Properties.Headers["x-acquired-count"] = int64(e.Acquired)
	if e.Failed > 0 {
		m.Properties.Headers["x-delivery-count"] = int64(e.Failed)
	}
	e.Message = m
	return e
}

// Reject settles a delivery, either requeueing it or dead-lettering/dropping it.
func (q *Queue) Reject(c *Consumer, id uint64, requeue bool) bool {
	if q.qq != nil {
		if t := q.qq.targetOf(c); t != nil {
			return t.Reject(c, id, requeue)
		}
		return false
	}
	if q.remote != nil && !requeue {
		return q.remote.settle(q, c, settleReject, id)
	}
	if requeue || q.stream != nil {
		return q.giveBack(c, id, true)
	}
	q.mu.Lock()
	e, ok := q.unacked[id]
	if !ok {
		q.mu.Unlock()
		return false
	}
	delete(q.unacked, id)
	delete(q.deadlines, id)
	if c != nil && c.InFlight > 0 {
		c.InFlight--
	}
	q.stats.Ack++
	q.cond.Broadcast()
	log := q.log
	q.mu.Unlock()
	q.forget(log, e)
	q.deadLetter(e, "rejected")
	return true
}

// Get pops one ready message. When noAck is false the caller must settle it.
func (q *Queue) Get(noAck bool) (model.Entry, int, bool) {
	if q.qq != nil {
		if t := q.qq.waitTarget(5 * time.Second); t != nil {
			return t.Get(noAck)
		}
		return model.Entry{}, 0, false
	}
	if q.remote != nil {
		return q.remote.get(q, noAck)
	}
	if q.stream != nil {
		return model.Entry{}, 0, false
	}
	var gone []model.Entry
	now := time.Now()
	q.mu.Lock()
	q.touchLocked()
	for q.headReadyLocked() {
		e := q.popLocked()
		if expired(e, now) {
			gone = append(gone, e)
			continue
		}
		q.scheduleExpiryLocked()
		if !noAck {
			q.unacked[e.ID] = e
			q.trackDeadlineLocked(e.ID, nil)
		}
		log := q.log
		q.stats.Deliver++
		if e.Redelivered {
			q.stats.Redeliver++
		}
		n := q.readyLenLocked()
		q.mu.Unlock()
		q.discard(gone, "expired")
		if noAck {
			q.forget(log, e)
		} else if q.qrep != nil {
			q.qrep.delivered(e.ID)
		}
		return deliveryView(e), n, true
	}
	q.mu.Unlock()
	q.discard(gone, "expired")
	return model.Entry{}, 0, false
}

// GetMessages removes up to count ready messages for the management API's
// get-messages operation. With requeue, the messages are put back at the head
// in their original order and marked redelivered, as RabbitMQ does; the
// returned copies keep the redelivered flag they had when fetched. remaining
// is the number of ready messages left after each fetch.
func (q *Queue) GetMessages(count int, requeue bool) (got []model.Entry, remaining []int) {
	if q.qq != nil {
		if e := q.qq.engineQueue(); e != nil {
			return e.GetMessages(count, requeue)
		}
		return nil, nil
	}
	if q.remote != nil {
		return nil, nil
	}
	var gone []model.Entry
	now := time.Now()
	q.mu.Lock()
	q.touchLocked()
	for len(got) < count && q.headReadyLocked() {
		e := q.popLocked()
		if expired(e, now) {
			gone = append(gone, e)
			continue
		}
		q.stats.Deliver++
		got = append(got, e)
		remaining = append(remaining, q.readyLenLocked())
	}
	if requeue {
		for i := len(got) - 1; i >= 0; i-- {
			e := got[i]
			e.Redelivered = true
			q.prependLocked(e)
		}
	}
	q.scheduleExpiryLocked()
	log := q.log
	q.mu.Unlock()
	q.discard(gone, "expired")
	if requeue {
		q.cond.Broadcast()
	} else {
		for _, e := range got {
			q.forget(log, e)
		}
	}
	return got, remaining
}

// QueueInfo is a consistent snapshot of a queue for management and metrics.
type QueueInfo struct {
	Ready      int
	Unacked    int
	ReadyBytes int64
	// Ready messages in memory and paged out to disk.
	ReadyRAM      int
	ReadyRAMBytes int64
	Paged         int
	PagedBytes    int64
	UnackedBytes  int64
	Consumers     int
	Stats         QueueStats
	Options       QueueOptions
	Policy        string
	// OperatorPolicy and PolicyDefinition: the operator policy applied and
	// the effective definition of both policies.
	OperatorPolicy   string
	PolicyDefinition model.Table
	IdleSince        time.Time
}

// Info returns a snapshot of the queue's counters.
func (q *Queue) Info() QueueInfo {
	if q.qq != nil {
		var info QueueInfo
		if t := q.qq.target(); t != nil {
			info = t.Info()
		}
		q.mu.Lock()
		defer q.mu.Unlock()
		info.Options, info.Policy, info.OperatorPolicy, info.PolicyDefinition = q.Opts, q.policy, q.opPolicy, q.policyDef
		return info
	}
	if q.remote != nil {
		st, _ := q.remote.queueStatus(q)
		q.mu.Lock()
		defer q.mu.Unlock()
		return QueueInfo{Ready: st.Ready, Unacked: st.Unacked, ReadyBytes: st.ReadyBytes,
			ReadyRAM: st.ReadyRAM, ReadyRAMBytes: st.ReadyRAMBytes, Paged: st.Paged, PagedBytes: st.PagedBytes,
			UnackedBytes: st.UnackedBytes, Consumers: st.Consumers, Stats: st.Stats, Options: q.Opts,
			Policy: q.policy, OperatorPolicy: q.opPolicy, PolicyDefinition: q.policyDef, IdleSince: st.IdleSince}
	}
	streamCount := -1
	if q.stream != nil {
		streamCount = q.stream.count()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	info := QueueInfo{
		Ready: q.readyLenLocked(), Unacked: len(q.unacked), ReadyBytes: q.bytes,
		ReadyRAM: q.resident, ReadyRAMBytes: q.residentBytes, Paged: q.paged, PagedBytes: q.pagedBytes,
		Consumers: len(q.consumers), Stats: q.stats, Options: q.Opts, Policy: q.policy,
		OperatorPolicy: q.opPolicy, PolicyDefinition: q.policyDef,
	}
	for _, e := range q.unacked {
		info.UnackedBytes += int64(e.Size)
	}
	if streamCount >= 0 {
		info.Ready = streamCount
	}
	if len(q.consumers) == 0 {
		info.IdleSince = q.lastUsed
	}
	return info
}

// Purge removes ready messages, keeping unacknowledged ones recoverable.
func (q *Queue) Purge() int {
	if q.qq != nil {
		if t := q.qq.waitTarget(5 * time.Second); t != nil {
			return t.Purge()
		}
		return 0
	}
	if q.remote != nil {
		return q.remote.purge(q)
	}
	if q.stream != nil {
		return 0
	}
	q.mu.Lock()
	n := q.readyLenLocked()
	var locs, ids []uint64
	if q.log != nil {
		locs = make([]uint64, 0, n)
		q.eachReadyLocked(func(e *model.Entry) {
			if e.Loc != 0 {
				locs = append(locs, e.Loc)
			}
		})
	}
	if q.qrep != nil {
		q.eachReadyLocked(func(e *model.Entry) { ids = append(ids, e.ID) })
	}
	for i := range q.levels {
		q.levels[i].reset()
	}
	q.readyN = 0
	q.bytes = 0
	q.resident, q.residentBytes, q.paged, q.pagedBytes = 0, 0, 0, 0
	q.expAt = time.Time{}
	if q.expTimer != nil {
		q.expTimer.Stop()
	}
	log := q.log
	q.cond.Broadcast()
	q.mu.Unlock()
	if log != nil {
		log.Purge(locs)
	}
	if q.qrep != nil {
		q.qrep.settleAll(ids)
	}
	return n
}

// Close stops the queue and releases its log.
func (q *Queue) Close() error {
	if q.qq != nil {
		q.mu.Lock()
		q.closed = true
		q.mu.Unlock()
		q.qq.close(false)
		return nil
	}
	if q.remote != nil {
		q.remote.close(q)
		return nil
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil
	}
	q.closed = true
	if q.expTimer != nil {
		q.expTimer.Stop()
	}
	if q.ctTimer != nil {
		q.ctTimer.Stop()
	}
	if q.idleTimer != nil {
		q.idleTimer.Stop()
	}
	q.cond.Broadcast()
	consumers := make([]*Consumer, len(q.consumers))
	copy(consumers, q.consumers)
	log, temp := q.log, q.tempLog
	q.log = nil
	q.mu.Unlock()
	var streamErr error
	if q.stream != nil {
		streamErr = q.stream.close()
	}
	for _, c := range consumers {
		if n, ok := c.Sink.(interface{ ConsumerCancelled(*Consumer, string) }); ok {
			n.ConsumerCancelled(c, c.Tag)
		}
	}
	if q.stream != nil {
		return streamErr
	}
	switch {
	case log == nil:
		return nil
	case temp:
		return log.Destroy()
	default:
		return log.Close()
	}
}

// closeQuiet stops a quorum queue's engine as its node stops leading the
// queue: its consumers are not cancelled, as they move to the new leader,
// and the messages stay in the replicated state.
func (q *Queue) closeQuiet() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	for _, t := range []*time.Timer{q.expTimer, q.ctTimer, q.idleTimer} {
		if t != nil {
			t.Stop()
		}
	}
	q.cond.Broadcast()
	consumers := slices.Clone(q.consumers)
	log, temp := q.log, q.tempLog
	q.log = nil
	q.mu.Unlock()
	for _, c := range consumers {
		// The consumers of other nodes follow the leader from their side.
		if rc, ok := c.Sink.(*remoteConsumer); ok {
			rc.ConsumerCancelled(c, c.Tag)
		}
	}
	if log != nil && temp {
		_ = log.Destroy()
	}
}

// detachQuiet removes a consumer that moves to another queue: it is not
// cancelled.
func (q *Queue) detachQuiet(c *Consumer) {
	q.mu.Lock()
	for i, other := range q.consumers {
		if other == c {
			q.consumers = append(q.consumers[:i], q.consumers[i+1:]...)
			break
		}
	}
	var p *proxy
	if q.remote != nil {
		p = q.remote.proxies[c]
	}
	q.cond.Broadcast()
	q.mu.Unlock()
	if p != nil {
		p.cancel(true)
	}
}

// Closed reports whether the queue has been closed.
func (q *Queue) Closed() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed
}

func (q *Queue) deadLetter(e model.Entry, reason string) {
	q.mu.Lock()
	has := q.Opts.HasDeadLetter
	dlx := q.Opts.DeadLetterExchange
	dlxKey := q.Opts.DeadLetterKey
	q.mu.Unlock()
	if !has {
		return
	}
	msg := e.Message.Clone()
	if msg.Properties.Headers == nil {
		msg.Properties.Headers = model.Table{}
	}
	h := msg.Properties.Headers
	key := dlxKey
	if key == "" {
		key = e.Message.RoutingKey
	}
	routingKeys := []any{e.Message.RoutingKey}
	if cc, ok := h["CC"].([]any); ok {
		routingKeys = append(routingKeys, cc...)
	}
	origExpiration := msg.Properties.Expiration
	msg.Properties.Expiration = ""

	// x-death holds one entry per (queue, reason), most recent first. A
	// repeated death increments count and moves the entry to the front.
	var old []any
	if v, ok := h["x-death"].([]any); ok {
		old = v
	}
	deaths := make([]any, 0, len(old)+1)
	var death model.Table
	for _, d := range old {
		t := asTable(d)
		if death == nil && t != nil && strArg(t["queue"]) == q.Name && strArg(t["reason"]) == reason {
			death = make(model.Table, len(t))
			for k, v := range t {
				death[k] = v
			}
			continue
		}
		deaths = append(deaths, d)
	}
	now := time.Now().UTC().Truncate(time.Second)
	if death == nil {
		death = model.Table{
			"count":        int64(1),
			"reason":       reason,
			"queue":        q.Name,
			"exchange":     e.Message.Exchange,
			"routing-keys": routingKeys,
			"time":         now,
		}
		if origExpiration != "" {
			death["original-expiration"] = origExpiration
		}
	} else {
		death["count"] = intArg(death["count"]) + 1
		death["time"] = now
	}
	deaths = append([]any{death}, deaths...)
	h["x-death"] = deaths
	if _, ok := h["x-first-death-reason"]; !ok {
		h["x-first-death-reason"] = reason
		h["x-first-death-queue"] = q.Name
		h["x-first-death-exchange"] = e.Message.Exchange
	}
	h["x-last-death-reason"] = reason
	h["x-last-death-queue"] = q.Name
	h["x-last-death-exchange"] = e.Message.Exchange

	msg.Exchange = dlx
	msg.RoutingKey = key
	// A message dead-lettered after it was delivered arrives redelivered,
	// as in RabbitMQ, and its AMQP 1.0 delivery-count counts that delivery.
	afterDelivery := reason == "rejected" || reason == "delivery_limit"
	if afterDelivery {
		msg.DeliveryCount++
	}
	q.VHost.publishDeadLetter(dlx, key, msg, afterDelivery)
	st := &q.VHost.broker.stats
	switch reason {
	case "expired":
		st.DeadLetteredExpired.Add(1)
	case "maxlen":
		st.DeadLetteredMaxlen.Add(1)
	case "rejected":
		st.DeadLetteredRejected.Add(1)
	case "delivery_limit":
		st.DeadLetteredDeliveryLimit.Add(1)
	}
}

func asTable(v any) model.Table {
	switch t := v.(type) {
	case model.Table:
		return t
	case map[string]any:
		return model.Table(t)
	}
	return nil
}

// deadLetterCycle reports whether dead-lettering a message to queue would
// form a cycle without any rejection, in which case RabbitMQ drops it.
func deadLetterCycle(deaths []any, queue string) bool {
	for _, d := range deaths {
		t := asTable(d)
		if t == nil {
			continue
		}
		if strArg(t["reason"]) == "rejected" {
			return false
		}
		if strArg(t["queue"]) == queue {
			return true
		}
	}
	return false
}

// Options returns a copy of the effective queue options.
// Type is the queue type reported by the management API and AMQP 1.0
// management.
func (q *Queue) Type() string {
	if q.Kind != "" {
		return q.Kind
	}
	if t := q.Options().QueueType; t != "" {
		return t
	}
	return "classic"
}

func (q *Queue) Options() QueueOptions {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.Opts
}

// Stats returns a snapshot of queue counters.
func (q *Queue) Stats() QueueStats {
	if q.qq != nil {
		if t := q.qq.target(); t != nil {
			return t.Stats()
		}
		return QueueStats{}
	}
	if q.remote != nil {
		st, _ := q.remote.queueStatus(q)
		return st.Stats
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.stats
}

// DepthNow is Depth for a declare or a delete, which reports what the queue
// holds now: it asks another node holding the queue again rather than use
// its last answer, and a quorum queue member without a leader counts its
// own copy, as RabbitMQ does.
func (q *Queue) DepthNow() (ready, unacked int) {
	if q.qq != nil {
		if t := q.qq.target(); t != nil {
			return t.DepthNow()
		}
		if _, sm := q.qq.member(); sm != nil {
			sm.mu.Lock()
			defer sm.mu.Unlock()
			return len(sm.msgs), 0
		}
		return 0, 0
	}
	if q.remote != nil {
		st, _ := q.remote.status(q, 0)
		return st.Ready, st.Unacked
	}
	return q.Depth()
}

// Depth returns ready and unacknowledged message counts.
func (q *Queue) Depth() (ready, unacked int) {
	if q.qq != nil {
		if t := q.qq.target(); t != nil {
			return t.Depth()
		}
		return 0, 0
	}
	if q.remote != nil {
		st, _ := q.remote.queueStatus(q)
		return st.Ready, st.Unacked
	}
	if q.stream != nil {
		return q.stream.count(), 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.readyLenLocked(), len(q.unacked)
}

// Consumers returns a copy of the consumer list.
func (q *Queue) Consumers() []*Consumer {
	if q.qq != nil {
		if e := q.qq.engineQueue(); e != nil {
			return e.Consumers()
		}
		return q.qq.localConsumers()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]*Consumer, len(q.consumers))
	copy(out, q.consumers)
	return out
}

// HasConsumers reports whether any consumer is registered.
func (q *Queue) HasConsumers() bool {
	if q.qq != nil {
		if t := q.qq.target(); t != nil {
			return t.HasConsumers()
		}
		return len(q.qq.localConsumers()) > 0
	}
	if q.remote != nil {
		st, _ := q.remote.queueStatus(q)
		return st.Consumers > 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.consumers) > 0
}

// ChannelRef is implemented by delivery sinks that belong to a numbered
// protocol channel, so the management API can say where a consumer lives.
type ChannelRef interface {
	ChannelRef() (connID uint64, channel int)
}

// SetSoftLimit makes the queue drop its oldest ready messages beyond n (none
// when n is not positive), like RabbitMQ's MQTT QoS 0 queue.
func (q *Queue) SetSoftLimit(n int) {
	q.mu.Lock()
	q.softLimit = n
	q.mu.Unlock()
}

// FederationState reports what RabbitMQ's queue decorators are told: whether
// the queue has no ready messages, and whether a consumer that can take a
// message has a priority of 0 or more (rabbit_federation_queue runs its
// link then, and pauses it otherwise).
func (q *Queue) FederationState() (empty, activeUnfederated bool) {
	if q.qq != nil {
		if e := q.qq.engineQueue(); e != nil {
			return e.FederationState()
		}
		return true, false
	}
	if q.stream != nil {
		return false, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	best, has := -1<<30, false
	for _, c := range q.consumers {
		if !c.Closed && c.canDeliver() && c.Priority > best {
			best, has = c.Priority, true
		}
	}
	return q.readyLenLocked() == 0, has && best >= 0
}
