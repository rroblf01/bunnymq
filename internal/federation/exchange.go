package federation

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqpclient"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// internalExchangeCheck is how often an exchange link checks that its
// internal upstream exchange still exists (internal_exchange_check_interval).
var internalExchangeCheck = 90 * time.Second

// upstreamQueueName is the queue an exchange link consumes from on the
// upstream (rabbit_federation_exchange_link:upstream_queue_name).
func upstreamQueueName(upstreamX, upstreamVHost, cluster, downVHost, downX string) string {
	down := ""
	switch {
	case downVHost != upstreamVHost:
		down = ":" + downVHost + ":" + downX
	case downX != upstreamX:
		down = ":" + downX
	}
	return "federation: " + upstreamX + " -> " + cluster + down
}

type bindingKey struct {
	key  string
	args string // canonical JSON of the arguments
}

func bindingKeyOf(key string, args model.Table) bindingKey {
	data, _ := json.Marshal(broker.ErlangTable(args))
	return bindingKey{key, string(data)}
}

// exchangeSession runs an exchange link until it fails, is restarted or is
// stopped.
func (l *link) exchangeSession() error {
	m := l.m
	v, ok := m.Broker.VHost(l.key.vhost)
	if !ok {
		return errRestart
	}
	x, ok := v.Exchange(l.key.name)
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
	up, uri, err := l.remote()
	if err != nil {
		return err
	}
	cleanup := l.up.CleanupMode != "never"
	cluster := m.Broker.ClusterName()
	uname, _ := up.conn.ServerProperties["cluster_name"].(string)
	uvhost := uri.VHost
	q := upstreamQueueName(l.up.Exchange, uvhost, cluster, l.key.vhost, l.key.name)

	m.mu.Lock()
	old := m.suffix[l.key]
	m.mu.Unlock()
	if old == "" {
		old = "A"
	}
	suffix := "B"
	if old == "B" {
		suffix = "A"
	}
	intX := q + " " + suffix
	defer func() {
		// rabbit_federation_exchange_link:terminate deletes the upstream
		// queue and internal exchange when the connection is still up.
		if cleanup && up.conn.Err() == nil {
			_ = disposable(up.conn, func(ch *amqpclient.Channel) error { return ch.QueueDelete(q) })
			_ = disposable(up.conn, func(ch *amqpclient.Channel) error { return ch.ExchangeDelete(intX) })
		}
		up.close()
	}()

	// consume_from_upstream_queue.
	args := model.Table{}
	if l.up.Expires != nil {
		args["x-expires"] = *l.up.Expires
	}
	if l.up.MessageTTL != nil {
		args["x-message-ttl"] = *l.up.MessageTTL
	}
	args["x-internal-purpose"] = "federation"
	args["x-queue-type"] = l.up.QueueType
	if _, err := up.ch.QueueDeclare(q, false, true, false, false, args); err != nil {
		return closeError(err)
	}
	noAck := l.up.AckMode == "no-ack"
	if !noAck {
		if err := up.ch.Qos(uint16(min(l.up.Prefetch, 65535))); err != nil {
			return closeError(err)
		}
	}
	deliveries := make(chan amqpclient.Delivery, max(l.up.Prefetch, 1)+16)
	cancelled := make(chan struct{}, 1)
	if _, err := up.ch.Consume(q, "", noAck, false, nil, func(d amqpclient.Delivery) { deliveries <- d },
		func() { cancelled <- struct{}{} }); err != nil {
		return closeError(err)
	}

	// ensure_upstream_bindings.
	err = disposable(up.conn, func(ch *amqpclient.Channel) error {
		return ch.ExchangeDeclare(l.up.Exchange, x.Type, true, x.Durable, x.AutoDelete, x.Internal, x.Args)
	})
	if errCode(err) == 404 {
		err = up.ch.ExchangeDeclare(l.up.Exchange, x.Type, false, x.Durable, x.AutoDelete, x.Internal, x.Args)
	}
	if err != nil {
		return closeError(err)
	}
	_ = disposable(up.conn, func(ch *amqpclient.Channel) error { return ch.ExchangeDelete(intX) })
	purpose := model.Table{"x-internal-purpose": "federation"}
	xfuArgs := model.Table{"x-max-hops": l.up.MaxHops, "x-downstream-name": cluster,
		"x-downstream-vhost": l.key.vhost, "x-internal-purpose": "federation"}
	err = disposable(up.conn, func(ch *amqpclient.Channel) error {
		return ch.ExchangeDeclare(intX, broker.FederationUpstreamType, false, true, true, true, xfuArgs)
	})
	if errCode(err) == 503 { // an upstream without the federation plugin
		err = up.ch.ExchangeDeclare(intX, "fanout", false, true, true, true, purpose)
	}
	if err != nil {
		return closeError(err)
	}
	if err := up.ch.QueueBind(q, intX, "", nil); err != nil {
		return closeError(err)
	}
	m.mu.Lock()
	m.suffix[l.key] = suffix
	m.mu.Unlock()
	bound := map[bindingKey]bool{}
	sync := func() error {
		want := map[bindingKey]broker.BindingInfo{}
		for _, b := range x.Bindings() {
			want[bindingKeyOf(b.RoutingKey, b.Args)] = b
		}
		keys := make([]bindingKey, 0, len(want))
		for k := range want {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i].key+keys[i].args < keys[j].key+keys[j].args })
		for _, k := range keys {
			if bound[k] {
				continue
			}
			b := want[k]
			if a := l.bindArgs(b.Args, uname, uvhost, cluster, suffix); a != nil {
				if err := up.ch.ExchangeBind(intX, l.up.Exchange, b.RoutingKey, a); err != nil {
					return err
				}
			}
			bound[k] = true
		}
		for k := range bound {
			if _, ok := want[k]; ok {
				continue
			}
			delete(bound, k)
			b := l.lastArgs[k]
			if a := l.bindArgs(b, uname, uvhost, cluster, suffix); a != nil {
				if err := up.ch.ExchangeUnbind(intX, l.up.Exchange, k.key, a); err != nil {
					return err
				}
			}
		}
		l.lastArgs = map[bindingKey]model.Table{}
		for k, b := range want {
			l.lastArgs[k] = b.Args
		}
		return nil
	}
	if err := sync(); err != nil {
		return closeError(err)
	}
	if old != suffix {
		oldX := q + " " + old
		_ = disposable(up.conn, func(ch *amqpclient.Channel) error { return ch.ExchangeDelete(oldX) })
	}
	m.report(l.key, l.up, l.safeURI, "running", down.name, "")
	m.log().Info(fmt.Sprintf("Federation exchange '%s' in vhost '%s' connected to %s", l.key.name, l.key.vhost, l.safeURI))

	f := &forwarder{up: l.up, src: up.ch, dst: down.ch, unacked: map[uint64]uint64{}}
	headers := func(h model.Table) model.Table {
		info := model.Table{"uri": l.safeURI, "exchange": l.key.name}
		// The Erlang client keeps the table's order; ours is a map, which
		// the codec writes sorted. Clients read it as a table either way.
		return prependHeader(h, "x-received-from", l.receivedFrom(info, uname, uvhost))
	}
	forward := func(h model.Table) bool {
		return broker.FederationShouldForward(h, l.up.MaxHops, cluster, l.key.vhost)
	}
	check := time.NewTicker(internalExchangeCheck)
	defer check.Stop()
	for {
		select {
		case <-l.ctx.Done():
			return nil
		case <-l.restartCh:
			return errRestart
		case d := <-deliveries:
			l.redelivered = d.Redelivered
			if err := f.forward(d, l.key.name, d.RoutingKey, headers, forward); err != nil {
				return closeError(err)
			}
		case c := <-confirms:
			if err := f.confirmed(c); err != nil {
				return closeError(err)
			}
		case <-l.bindCh:
			if err := sync(); err != nil {
				return closeError(err)
			}
		case <-check.C:
			err := disposable(up.conn, func(ch *amqpclient.Channel) error {
				return ch.ExchangeDeclare(intX, broker.FederationUpstreamType, true, true, true, true, xfuArgs)
			})
			if errCode(err) == 404 {
				return errRestart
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

// receivedFrom is the x-received-from entry of a forwarded message
// (update_routing_headers).
func (l *link) receivedFrom(info model.Table, uname, uvhost string) model.Table {
	info["redelivered"] = l.redelivered
	if uname != "" {
		info["cluster-name"] = uname
	}
	if uvhost != "" {
		info["vhost"] = uvhost
	}
	return info
}

// bindArgs returns the arguments of the upstream binding for a downstream
// binding, with its x-bound-from entry, or nil when the binding must not be
// federated (bind_cmd and update_binding).
func (l *link) bindArgs(args model.Table, uname, uvhost, cluster, suffix string) model.Table {
	hops := l.up.MaxHops
	if prev, present := args["x-bound-from"]; present {
		all, isArray := prev.([]any)
		switch {
		case !isArray:
			hops = 0
		case broker.FederationAlreadySeen(uname, uvhost, all):
			hops = 0
		default:
			hops = min(previousHops(all)-1, l.up.MaxHops)
		}
	}
	if hops <= 0 {
		return nil
	}
	out := model.Table{}
	for k, v := range args {
		out[k] = v
	}
	entry := model.Table{"cluster-name": cluster, "vhost": l.key.vhost,
		"exchange": l.key.vhost + ":" + l.key.name + " " + suffix, "hops": int16(hops)}
	return prependHeader(out, "x-bound-from", entry)
}

func previousHops(all []any) int64 {
	if len(all) == 0 {
		return 0
	}
	t, ok := all[0].(model.Table)
	if !ok {
		return 0
	}
	switch n := t["hops"].(type) {
	case int16:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	case int8:
		return int64(n)
	}
	return 0
}
