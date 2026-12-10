package broker

import (
	"container/heap"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

// The x-delayed-message exchange type follows the RabbitMQ delayed message
// exchange plugin: a message published with a positive x-delay header (in
// milliseconds) is held by the vhost and routed through the exchange, by its
// x-delayed-type, once the delay has passed. Like the plugin:
//
//   - the publish itself routes nowhere, so a mandatory message is returned
//     and an alternate exchange gets a copy right away;
//   - the delayed message is kept by exchange name: deleting the exchange does
//     not drop it, and it is routed by whatever exchange has that name when it
//     is due, or dropped when there is none;
//   - its x-delay header becomes the negated delay;
//   - messages sent to a durable exchange survive a restart, whatever their
//     delivery mode.

const (
	// DelayedExchangeType is the exchange type of the delayed message plugin.
	DelayedExchangeType = "x-delayed-message"
	// maxDelay is the longest delay the plugin accepts (an Erlang timer);
	// longer delays route the message right away.
	maxDelay = math.MaxUint32
	// delayedLogName names the vhost's message store of delayed messages.
	// A NUL byte keeps it apart from queue names.
	delayedLogName = "\x00delayed-messages"
)

// validateDelayedType checks the x-delayed-type argument of a new delayed
// message exchange.
func validateDelayedType(args model.Table) *Error {
	typ, ok := stringValue(args["x-delayed-type"])
	switch {
	case !ok:
		return errf(CodePreconditionFail, "Invalid argument, 'x-delayed-type' must be an existing exchange type")
	case typ == DelayedExchangeType:
		return errf(CodePreconditionFail, "Invalid argument, '%s' can't be used for 'x-delayed-type'", DelayedExchangeType)
	case !routingType(typ):
		return errf(CodePreconditionFail, "invalid exchange type '%s'", typ)
	}
	return nil
}

func routingType(typ string) bool {
	switch typ {
	case "direct", "fanout", "topic", "headers":
		return true
	}
	return false
}

// messageDelay returns the delay a message asks for with its x-delay header:
// an integer or a decimal string of milliseconds. ok is false when the
// message is to be routed right away.
func messageDelay(headers model.Table) (time.Duration, bool) {
	v, present := headers["x-delay"]
	if !present {
		return 0, false
	}
	var ms int64
	switch x := v.(type) {
	case uint64:
		if x > maxDelay {
			return 0, false
		}
		ms = int64(x)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32:
		ms = intArg(x)
	case string, []byte:
		// The plugin parses strings as integers. It closes the connection
		// on any other string; such messages are routed right away here.
		s, _ := stringValue(x)
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, false
		}
		ms = n
	default:
		return 0, false
	}
	if ms <= 0 || ms > maxDelay {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

// delayedMessage is a message waiting for its delay to pass.
type delayedMessage struct {
	entry model.Entry // Message.Exchange and RoutingKey say where it goes
	due   time.Time
	index int // position in the heap
}

type delayedHeap []*delayedMessage

func (h delayedHeap) Len() int { return len(h) }
func (h delayedHeap) Less(i, j int) bool {
	if h[i].due.Equal(h[j].due) {
		return h[i].entry.ID < h[j].entry.ID
	}
	return h[i].due.Before(h[j].due)
}
func (h delayedHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *delayedHeap) Push(x any) {
	m := x.(*delayedMessage)
	m.index = len(*h)
	*h = append(*h, m)
}
func (h *delayedHeap) Pop() any {
	old := *h
	m := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return m
}

// delayedMessages holds the delayed messages of one vhost.
type delayedMessages struct {
	v *VHost

	mu      sync.Mutex
	pending delayedHeap
	counts  map[string]int // pending messages by exchange name
	timer   *time.Timer
	timerAt time.Time
	log     *store.QueueLog
	closed  bool
}

func newDelayedMessages(v *VHost) *delayedMessages {
	return &delayedMessages{v: v, counts: make(map[string]int)}
}

// recover loads the delayed messages a previous run persisted.
func (dm *delayedMessages) recover() error {
	b := dm.v.broker
	if !b.store.HasQueue(dm.v.Name, delayedLogName) {
		return nil
	}
	log, entries, err := b.store.OpenQueue(dm.v.Name, delayedLogName, b.SyncWrites(), -1)
	if err != nil {
		return err
	}
	dm.mu.Lock()
	defer dm.mu.Unlock()
	dm.log = log
	for _, e := range entries {
		dm.addLocked(&delayedMessage{entry: e, due: e.Expires.Time()})
	}
	dm.scheduleLocked()
	return nil
}

func (dm *delayedMessages) addLocked(m *delayedMessage) {
	heap.Push(&dm.pending, m)
	dm.counts[m.entry.Message.Exchange]++
}

// hold keeps msg, published to the durable or transient exchange ex, until
// its delay has passed. d, when not nil, waits for it to be on disk.
func (dm *delayedMessages) hold(ex *Exchange, routingKey string, msg *model.Message, delay time.Duration, d *durability) *Error {
	held := msg.Clone()
	if held.Properties.Headers == nil {
		held.Properties.Headers = model.Table{}
	}
	held.Properties.Headers["x-delay"] = -int64(delay / time.Millisecond)
	held.Exchange = ex.Name
	held.RoutingKey = routingKey
	now := time.Now()
	m := &delayedMessage{
		entry: model.Entry{ID: dm.v.broker.NextID(), Message: held, Enqueued: model.StampOf(now), Expires: model.StampOf(now.Add(delay))},
		due:   now.Add(delay),
	}
	dm.mu.Lock()
	defer dm.mu.Unlock()
	if dm.closed {
		return nil
	}
	if ex.Durable {
		if err := dm.persistLocked(m, d); err != nil {
			return err
		}
	}
	dm.addLocked(m)
	dm.scheduleLocked()
	return nil
}

func (dm *delayedMessages) persistLocked(m *delayedMessage, d *durability) *Error {
	b := dm.v.broker
	if dm.log == nil {
		log, entries, err := b.store.OpenQueue(dm.v.Name, delayedLogName, b.SyncWrites(), -1)
		if err != nil {
			return errf(CodeInternalError, "cannot open delayed message store: %v", err)
		}
		dm.log = log
		for _, e := range entries {
			log.Ack(e.Loc) // left over by a store that was not recovered
		}
	}
	var done func()
	if d != nil {
		d.add()
		done = d.release
	}
	loc, err := dm.log.Append(m.entry, done)
	if err != nil {
		if d != nil {
			d.release()
		}
		return errf(CodeInternalError, "cannot persist message: %v", err)
	}
	m.entry.Loc = loc
	return nil
}

// scheduleLocked arms the timer for the earliest due message.
func (dm *delayedMessages) scheduleLocked() {
	if dm.closed || len(dm.pending) == 0 {
		return
	}
	due := dm.pending[0].due
	if dm.timer != nil && !dm.timerAt.After(due) {
		return
	}
	if dm.timer != nil {
		dm.timer.Stop()
	}
	dm.timerAt = due
	dm.timer = time.AfterFunc(time.Until(due), dm.fire)
}

// fire routes every message whose delay has passed.
func (dm *delayedMessages) fire() {
	dm.mu.Lock()
	dm.timer = nil
	var due []*delayedMessage
	now := time.Now()
	for len(dm.pending) > 0 && !dm.pending[0].due.After(now) {
		m := heap.Pop(&dm.pending).(*delayedMessage)
		name := m.entry.Message.Exchange
		if dm.counts[name]--; dm.counts[name] <= 0 {
			delete(dm.counts, name)
		}
		due = append(due, m)
	}
	log := dm.log
	closed := dm.closed
	dm.mu.Unlock()
	if closed {
		return
	}
	for _, m := range due {
		dm.route(m, log)
	}
	dm.mu.Lock()
	dm.scheduleLocked()
	dm.mu.Unlock()
}

// route publishes a due message through the exchange with its name, then
// forgets it once every persisted copy is on disk.
func (dm *delayedMessages) route(m *delayedMessage, log *store.QueueLog) {
	var d *durability
	if m.entry.Loc != 0 && log != nil {
		loc := m.entry.Loc
		d = newDurability(func() { log.Ack(loc) })
	}
	msg := m.entry.Message
	if _, ok := dm.v.Exchange(msg.Exchange); ok {
		// accept marks an internal publish: it is not counted again.
		_, _ = dm.v.publish(msg.Exchange, msg.RoutingKey, msg, d, acceptAll, false)
	}
	if d != nil {
		d.release()
	}
}

func acceptAll(*Queue) bool { return true }

// Count returns the number of messages waiting in delayed exchanges with this
// name.
func (dm *delayedMessages) Count(exchange string) int {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return dm.counts[exchange]
}

// close stops the timer and closes the store. With destroy, the persisted
// messages are deleted too (the vhost is gone).
func (dm *delayedMessages) close(destroy bool) {
	dm.mu.Lock()
	if dm.closed {
		dm.mu.Unlock()
		return
	}
	dm.closed = true
	if dm.timer != nil {
		dm.timer.Stop()
		dm.timer = nil
	}
	log := dm.log
	dm.log = nil
	dm.pending = nil
	clear(dm.counts)
	dm.mu.Unlock()
	if log == nil {
		return
	}
	_ = log.Close()
	if destroy {
		_ = dm.v.broker.store.DeleteQueue(dm.v.Name, delayedLogName)
	}
}

// DelayedMessages returns the number of messages a delayed message exchange
// holds.
func (e *Exchange) DelayedMessages() int {
	if e.vhost == nil {
		return 0
	}
	return e.vhost.delayed.Count(e.Name)
}

// delayOf returns the delay of a message published to ex.
func delayOf(ex *Exchange, msg *model.Message) (time.Duration, bool) {
	if ex.Type != DelayedExchangeType {
		return 0, false
	}
	return messageDelay(msg.Properties.Headers)
}
