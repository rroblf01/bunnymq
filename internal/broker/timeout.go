package broker

import (
	"fmt"
	"sort"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// TimeoutSink is implemented by delivery sinks that handle a consumer timeout
// themselves. With closeChannel the sink closes its channel, which returns
// the deliveries; otherwise the queue already suspended the consumer and
// returned its deliveries, and the sink sends the cancellation.
type TimeoutSink interface {
	ConsumerTimedOut(c *Consumer, closeChannel bool)
}

// consumerTimeoutLocked returns the timeout for deliveries to c (nil for
// basic.get). As in RabbitMQ 4.3, only quorum queues enforce it: the
// consumer's x-consumer-timeout wins, then the queue's (the lower of the
// argument and the policy), then consumer_timeout.
func (q *Queue) consumerTimeoutLocked(c *Consumer) (time.Duration, bool) {
	if q.Opts.QueueType != "quorum" {
		return 0, false
	}
	if c != nil && c.HasTimeout {
		return c.Timeout, true
	}
	if q.Opts.HasConsumerTimeout {
		return q.Opts.ConsumerTimeout, true
	}
	if d := q.VHost.broker.cfg.ConsumerTimeout; d > 0 {
		return d, true
	}
	return 0, false
}

// trackDeadlineLocked starts the timeout of an unacknowledged delivery.
func (q *Queue) trackDeadlineLocked(id uint64, c *Consumer) {
	d, ok := q.consumerTimeoutLocked(c)
	if !ok {
		return
	}
	if q.deadlines == nil {
		q.deadlines = make(map[uint64]deliveryDeadline)
	}
	at := time.Now().Add(d)
	q.deadlines[id] = deliveryDeadline{c: c, at: at}
	q.armTimeoutLocked(at)
}

func (q *Queue) armTimeoutLocked(at time.Time) {
	if q.ctTimer != nil && !at.Before(q.ctAt) {
		return
	}
	if q.ctTimer != nil {
		q.ctTimer.Stop()
	}
	q.ctAt = at
	q.ctTimer = time.AfterFunc(time.Until(at), q.checkTimeouts)
}

// checkTimeouts handles the deliveries whose timeout passed. As in RabbitMQ
// 4.3, a consumer with one is notified with a cancellation and every delivery
// it holds is returned to the queue, marked redelivered; the consumer stays
// registered without receiving messages until the client cancels it or the
// queue goes away (with consumer_timeout_response = close_channel, its
// channel is closed instead). Timed-out basic.get deliveries are returned.
// Returned messages get a new delivery id, so a late acknowledgement of the
// old delivery cannot settle the message's next delivery.
func (q *Queue) checkTimeouts() {
	q.mu.Lock()
	q.ctTimer = nil
	if q.closed {
		q.mu.Unlock()
		return
	}
	now := time.Now()
	var consumers []*Consumer
	seen := map[*Consumer]bool{}
	var returned []uint64
	for id, d := range q.deadlines {
		switch {
		case d.at.After(now):
		case d.c == nil:
			returned = append(returned, id)
		case !seen[d.c]:
			seen[d.c] = true
			consumers = append(consumers, d.c)
		}
	}
	closeChannel := q.VHost.broker.cfg.ConsumerTimeoutClose
	var cancelled, closing []*Consumer
	for _, c := range consumers {
		_, handles := c.Sink.(TimeoutSink)
		if closeChannel && handles {
			// The channel returns the deliveries when it closes.
			for id, d := range q.deadlines {
				if d.c == c {
					delete(q.deadlines, id)
				}
			}
			closing = append(closing, c)
			continue
		}
		c.TimedOut = true
		c.InFlight = 0
		for id, d := range q.deadlines {
			if d.c == c {
				returned = append(returned, id)
			}
		}
		cancelled = append(cancelled, c)
	}
	// Put the messages back in delivery order, the oldest at the head.
	sort.Slice(returned, func(i, j int) bool { return returned[i] > returned[j] })
	for _, id := range returned {
		e, ok := q.unacked[id]
		delete(q.deadlines, id)
		if !ok {
			continue
		}
		delete(q.unacked, id)
		e.ID = q.VHost.broker.NextID()
		e.Redelivered = true
		e.Acquired++ // a timeout is not a failed delivery
		q.prependLocked(e)
		q.stats.Redeliver++
	}
	if len(returned) > 0 {
		q.scheduleExpiryLocked()
	}
	var next time.Time
	for _, d := range q.deadlines {
		if next.IsZero() || d.at.Before(next) {
			next = d.at
		}
	}
	if !next.IsZero() {
		q.armTimeoutLocked(next)
	}
	q.cond.Broadcast()
	q.mu.Unlock()

	for _, c := range cancelled {
		switch s := c.Sink.(type) {
		case TimeoutSink:
			s.ConsumerTimedOut(c, false)
		case interface{ ConsumerCancelled(*Consumer, string) }:
			s.ConsumerCancelled(c, c.Tag)
		}
	}
	for _, c := range closing {
		c.Sink.(TimeoutSink).ConsumerTimedOut(c, true)
	}
}

// ConsumerTimeout returns the timeout that applies to c's deliveries, if any.
func (q *Queue) ConsumerTimeout(c *Consumer) (time.Duration, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.consumerTimeoutLocked(c)
}

// ConsumerTimeoutArg validates a basic.consume x-consumer-timeout argument
// for q as RabbitMQ 4.3 does and returns it.
func (q *Queue) ConsumerTimeoutArg(args model.Table) (time.Duration, bool, *Error) {
	v, ok := args["x-consumer-timeout"]
	if !ok {
		return 0, false, nil
	}
	if err := checkConsumerTimeout(q.VHost.Name, q.Name, q.Opts.QueueType, v); err != nil {
		return 0, false, err
	}
	n, _ := wholeNumber(v)
	return time.Duration(n) * time.Millisecond, true, nil
}

// checkConsumerTimeout validates x-consumer-timeout, which RabbitMQ 4.3 only
// accepts for quorum queues.
func checkConsumerTimeout(vhost, queue, queueType string, v any) *Error {
	if queueType != "quorum" {
		return errf(CodePreconditionFail, "invalid arg 'x-consumer-timeout' for queue '%s' in vhost '%s' of queue type rabbit_%s_queue", queue, vhost, queueType)
	}
	n, isInt := wholeNumber(v)
	switch {
	case !isInt:
		return errf(CodePreconditionFail, "invalid arg 'x-consumer-timeout' for queue '%s' in vhost '%s': %s", queue, vhost, fmt.Sprintf("\"expected integer, got %s\"", fieldType(v)))
	case n < 0:
		return errf(CodePreconditionFail, "invalid arg 'x-consumer-timeout' for queue '%s' in vhost '%s': {value_negative,%d}", queue, vhost, n)
	}
	return nil
}
