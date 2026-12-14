package federation

import (
	"fmt"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqpclient"
	"github.com/rroblf01/bunnymq/internal/model"
)

// queuePoll is how often a queue link looks at its queue's consumers, to
// consume from the upstream only while the queue is empty and has an active
// consumer (rabbit_federation_queue:consumer_state_changed).
var queuePoll = 50 * time.Millisecond

// queueSession runs a queue link until it fails, is restarted or is stopped.
func (l *link) queueSession() error {
	m := l.m
	v, ok := m.Broker.VHost(l.key.vhost)
	if !ok {
		return errRestart
	}
	lq, ok := v.Queue(l.key.name)
	if !ok {
		return errRestart
	}
	down, err := l.local()
	if err != nil {
		return err
	}
	defer down.close()
	confirms := make(chan confirm, 4096)
	if l.up.AckMode == "on-confirm" {
		if err := down.ch.ConfirmSelect(func(tag uint64, multiple, ack bool) {
			confirms <- confirm{tag, multiple, ack}
		}); err != nil {
			return closeError(err)
		}
	}
	up, _, err := l.remote()
	if err != nil {
		return err
	}
	defer up.close()
	// check_upstream_suitable.
	caps, _ := up.conn.ServerProperties["capabilities"].(model.Table)
	if p, _ := caps["consumer_priorities"].(bool); !p {
		return &linkError{status: "error", err: "upstream_lacks_consumer_priorities"}
	}
	uq := l.up.Queue
	err = disposable(up.conn, func(ch *amqpclient.Channel) error {
		_, err := ch.QueueDeclare(uq, true, lq.Durable, false, lq.AutoDelete, lq.Args)
		return err
	})
	if errCode(err) == 404 {
		_, err = up.ch.QueueDeclare(uq, false, lq.Durable, false, lq.AutoDelete, lq.Args)
	}
	if err != nil {
		return closeError(err)
	}
	noAck := l.up.AckMode == "no-ack"
	if !noAck {
		if err := up.ch.Qos(uint16(min(l.up.Prefetch, 65535))); err != nil {
			return closeError(err)
		}
	}
	m.report(l.key, l.up, l.safeURI, "running", down.name, "")
	m.log().Info(fmt.Sprintf("Federation queue '%s' in vhost '%s' connected to %s", l.key.name, l.key.vhost, l.safeURI))

	deliveries := make(chan amqpclient.Delivery, max(l.up.Prefetch, 1)+16)
	cancelled := make(chan struct{}, 1)
	running := false
	f := &forwarder{up: l.up, src: up.ch, dst: down.ch, unacked: map[uint64]uint64{}}
	headers := func(h model.Table) model.Table { return l.queueHeaders(h) }
	always := func(model.Table) bool { return true }
	poll := time.NewTicker(queuePoll)
	defer poll.Stop()
	for {
		select {
		case <-l.ctx.Done():
			return nil
		case <-l.restartCh:
			return errRestart
		case <-poll.C:
			empty, active := lq.FederationState()
			switch run := empty && active; {
			case run && !running:
				_, err := up.ch.Consume(uq, l.up.ConsumerTag, noAck, false, model.Table{"x-priority": int64(-1)},
					func(d amqpclient.Delivery) { deliveries <- d }, func() { cancelled <- struct{}{} })
				if err != nil {
					return closeError(err)
				}
				running = true
			case !run && running:
				if err := up.ch.Cancel(l.up.ConsumerTag); err != nil {
					return closeError(err)
				}
				running = false
			}
		case d := <-deliveries:
			l.redelivered = d.Redelivered
			l.origin = [2]string{d.Exchange, d.RoutingKey}
			if err := f.forward(d, "", l.key.name, headers, always); err != nil {
				return closeError(err)
			}
		case c := <-confirms:
			if err := f.confirmed(c); err != nil {
				return closeError(err)
			}
		case <-cancelled:
			return &linkError{status: "error", err: "basic_cancel"}
		case <-up.conn.Done():
			return closeError(up.conn.Err())
		case <-up.ch.Done():
			return closeError(up.ch.Err())
		case <-down.conn.Done():
			return closeError(down.conn.Err())
		case <-down.ch.Done():
			return closeError(down.ch.Err())
		}
	}
}

// queueHeaders adds the queue link's x-received-from entry, keeping a visit
// count per upstream (rabbit_federation_queue_link:update_headers).
func (l *link) queueHeaders(h model.Table) model.Table {
	if h == nil {
		h = model.Table{}
	}
	info := model.Table{"uri": l.safeURI, "queue": l.key.name}
	count := int64(0)
	if been, ok := h["x-received-from"].([]any); ok {
		var rest []any
		for _, e := range been {
			t, isTable := e.(model.Table)
			if isTable && visitMatch(t, info) {
				if count == 0 {
					count = visitCount(t)
				}
				continue
			}
			rest = append(rest, e)
		}
		if rest == nil {
			rest = []any{}
		}
		h["x-received-from"] = rest
	} else {
		h["x-original-exchange"] = l.origin[0]
		h["x-original-routing-key"] = l.origin[1]
	}
	if cc, ok := h["CC"]; ok {
		delete(h, "CC")
		h["x-original-cc"] = cc
	}
	info["redelivered"] = l.redelivered
	info["visit-count"] = count + 1
	return prependHeader(h, "x-received-from", info)
}

// visitMatch compares the uri, virtual_host and queue of two entries, as
// RabbitMQ does (an entry never has virtual_host, so it is absent in both).
func visitMatch(t, info model.Table) bool {
	for _, k := range []string{"uri", "virtual_host", "queue"} {
		a, aok := t[k]
		b, bok := info[k]
		if aok != bok || fmt.Sprint(a) != fmt.Sprint(b) {
			return false
		}
	}
	return true
}

func visitCount(t model.Table) int64 {
	switch n := t["visit-count"].(type) {
	case int64:
		return n
	case int32:
		return int64(n)
	case int16:
		return int64(n)
	}
	return 0
}
