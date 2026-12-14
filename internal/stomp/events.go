package stomp

import (
	"fmt"
	"strings"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Events of the event exchange about STOMP connections. RabbitMQ's STOMP
// plugin runs each connection as a direct AMQP 0-9-1 connection with one
// channel, so its events are those of that connection and channel.

func (c *conn) connName() string {
	return c.nc.RemoteAddr().String() + " -> " + c.nc.LocalAddr().String()
}

// negotiateVersion is the highest version both sides support.
func negotiateVersion(accept string) string {
	best := "1.0"
	for _, v := range strings.Split(accept, ",") {
		if v = strings.TrimSpace(v); (v == "1.1" || v == "1.2") && v > best {
			best = v
		}
	}
	return best
}

func (c *conn) emitAuthentication(ok bool, user string) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	if ok {
		b.Emit("user.authentication.success", "", model.Table{"name": user, "connection_type": "direct"})
		return
	}
	b.Emit("user.authentication.failure", "", model.Table{"name": user, "connection_type": "direct",
		"error": broker.ErlangCharList(fmt.Sprintf("user '%s' - invalid credentials", user))})
}

func (c *conn) emitConnectionCreated() {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	h := broker.NetworkHeaders(c.nc, model.Table{
		"name": c.connName(), "pid": c.pid, "node": b.NodeName(), "type": "direct",
		"user": c.user, "vhost": c.v.Name, "protocol": fmt.Sprintf("{'STOMP',%q}", c.version),
		"channel_max": int32(1), "channels": int32(1), "frame_max": int32(0), "connected_at": c.connectedAt.UnixMilli(),
		"client_properties": []any{`{<<"product">>,longstr,<<"STOMP client">>}`},
	})
	b.Emit("connection.created", c.user, h)
	b.Emit("channel.created", c.user, model.Table{
		"name": c.connName() + " (1)", "number": int32(1), "pid": c.chPid, "connection": c.pid,
		"user": c.user, "vhost": c.v.Name,
	})
}

func (c *conn) emitClosed(consumers int) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	b.Emit("connection.closed", "", model.Table{"name": c.connName(), "pid": c.pid, "node": b.NodeName()})
	b.Emit("channel.closed", c.user, model.Table{"pid": c.chPid, "consumer_count": int32(consumers)})
}

// emitConsumer publishes consumer.created or consumer.deleted; RabbitMQ
// tags STOMP consumers "T_" and the subscription id.
func (c *conn) emitConsumer(created bool, consumer *broker.Consumer) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	ev := broker.ConsumerEvent{Tag: "T_" + consumer.Tag, Queue: consumer.Queue.Name, VHost: c.v.Name,
		Channel: c.chPid, AckRequired: !consumer.NoAck, Prefetch: consumer.Prefetch}
	if created {
		b.EmitConsumerCreated(c.user, ev)
		return
	}
	b.EmitConsumerDeleted(c.user, ev)
}
