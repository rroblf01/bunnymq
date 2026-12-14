package mqtt

import (
	"fmt"
	"strconv"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Events of the event exchange about MQTT connections and consumers, with
// RabbitMQ 4.3's headers.

func (c *conn) connName() string {
	return c.nc.RemoteAddr().String() + " -> " + c.nc.LocalAddr().String()
}

func (c *conn) emitAuthentication(ok bool, user string) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	name := "user.authentication.success"
	if !ok {
		name = "user.authentication.failure"
	}
	b.Emit(name, "", model.Table{"name": user, "connection_name": c.connName(), "connection_type": "network"})
}

// protocolTerm is the connection's protocol as RabbitMQ's events show it.
func (c *conn) protocolTerm() string {
	switch c.level {
	case 5:
		return "{'MQTT',{5,0}}"
	case 3:
		return "{'MQTT',{3,1,0}}"
	}
	return "{'MQTT',{3,1,1}}"
}

// emitConnection publishes connection.created or connection.closed, which
// carry the same headers for MQTT.
func (c *conn) emitConnection(event string) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	h := broker.TLSHeaders(broker.NetworkHeaders(c.nc, model.Table{
		"name": c.connName(), "pid": c.pid, "node": b.NodeName(), "user": c.user, "vhost": c.v.Name,
		"protocol": c.protocolTerm(), "auth_mechanism": "none", "channel_max": int32(0), "frame_max": int32(0),
		"timeout": int32(c.keepAlive), "connected_at": c.connectedAt.UnixMilli(),
		"client_properties": []any{fmt.Sprintf("{client_id,longstr,<<%s>>}", strconv.Quote(c.clientID))},
	}))
	b.Emit(event, c.user, h)
}

// emitConsumer publishes consumer.created or consumer.deleted. RabbitMQ's
// MQTT consumers are all tagged "mqtt"; QoS 0 queues are consumed without
// acknowledgements.
func (c *conn) emitConsumer(created bool, actor string, consumer *broker.Consumer) {
	b := c.srv.Broker
	if !b.EventsEnabled() {
		return
	}
	ev := broker.ConsumerEvent{Tag: "mqtt", Queue: consumer.Queue.Name, VHost: c.v.Name, Channel: c.pid,
		AckRequired: consumerQoS(consumer.Tag) > 0, Prefetch: consumer.Prefetch}
	if created {
		b.EmitConsumerCreated(actor, ev)
		return
	}
	b.EmitConsumerDeleted(actor, ev)
}
