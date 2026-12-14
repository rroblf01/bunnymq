package broker

import (
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// TraceExchange is the firehose tracer's exchange. Every vhost has it, as in
// RabbitMQ; while tracing is on for the vhost, each publish and each delivery
// is copied to it.
const TraceExchange = "amq.rabbitmq.trace"

// TraceSource identifies the connection and channel a traced publish came
// from or a traced delivery went to.
type TraceSource struct {
	Connection string // the connection's name, "client -> server"
	User       string
	Channel    int
}

// Tracing reports whether the firehose tracer is on for the vhost.
func (v *VHost) Tracing() bool { return v.tracing.Load() }

// SetTracing turns the firehose tracer on or off and persists the setting.
func (v *VHost) SetTracing(on bool) error {
	if v.Tracing() == on {
		return nil
	}
	return v.broker.exec(&command{Op: opTracing, VHost: v.Name, On: on})
}

func applyTracing(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	if v.tracing.Swap(c.On) != c.On {
		return b.save()
	}
	return nil
}

// TracePublish copies a message published to an exchange to the trace
// exchange, with the queues it was routed to. The caller checks Tracing.
func (v *VHost) TracePublish(src TraceSource, exchange, routingKey string, msg *model.Message, routed []*Queue) {
	if exchange == TraceExchange {
		return
	}
	names := make([]any, len(routed))
	for i, q := range routed {
		names[i] = q.Name
	}
	h := v.traceHeaders(src, exchange, routingKeys(routingKey, msg), msg)
	h["routed_queues"] = names
	v.trace("publish."+exchange, h, msg.Body)
}

// TraceDeliver copies a message delivered from a queue (to a consumer or
// basic.get) to the trace exchange. The caller checks Tracing.
func (v *VHost) TraceDeliver(src TraceSource, queue string, msg *model.Message, redelivered bool) {
	if msg.Exchange == TraceExchange {
		return
	}
	h := v.traceHeaders(src, msg.Exchange, routingKeys(msg.RoutingKey, msg), msg)
	h["redelivered"] = int32(0)
	if redelivered {
		h["redelivered"] = int32(1)
	}
	v.trace("deliver."+queue, h, msg.Body)
}

func (v *VHost) traceHeaders(src TraceSource, exchange string, keys []string, msg *model.Message) model.Table {
	rk := make([]any, len(keys))
	for i, k := range keys {
		rk[i] = k
	}
	return model.Table{
		"exchange_name": exchange,
		"routing_keys":  rk,
		"properties":    traceProperties(msg.Properties),
		"node":          v.broker.cfg.NodeName,
		"vhost":         v.Name,
		"user":          src.User,
		"connection":    src.Connection,
		"channel":       int32(src.Channel),
	}
}

// traceProperties is a message's properties as a table, as the tracer
// reports them: AMQP names, unset ones left out.
func traceProperties(p model.Properties) model.Table {
	t := model.Table{}
	for k, s := range map[string]string{
		"content_type": p.ContentType, "content_encoding": p.ContentEncoding,
		"correlation_id": p.CorrelationID, "reply_to": p.ReplyTo,
		"expiration": p.Expiration, "message_id": p.MessageID, "type": p.Type,
		"user_id": p.UserID, "app_id": p.AppID, "cluster_id": p.ClusterID,
	} {
		if s != "" {
			t[k] = s
		}
	}
	if p.Headers != nil { // an empty table is reported, as by RabbitMQ
		t["headers"] = p.Headers
	}
	if p.DeliveryMode != 0 {
		t["delivery_mode"] = int32(p.DeliveryMode)
	}
	if p.Priority != 0 {
		t["priority"] = int32(p.Priority)
	}
	if p.Timestamp != 0 {
		t["timestamp"] = time.Unix(p.Timestamp, 0)
	}
	return t
}

// trace routes a trace message through the (internal) trace exchange. It is
// transient and has no properties but its headers, like RabbitMQ's.
func (v *VHost) trace(routingKey string, headers model.Table, body []byte) {
	ex, ok := v.Exchange(TraceExchange)
	if !ok {
		return
	}
	msg := &model.Message{Exchange: TraceExchange, RoutingKey: routingKey,
		Properties: model.Properties{Headers: headers}, Body: body}
	for _, q := range v.route(ex, routingKey, msg) {
		_, _ = q.offer(model.Entry{ID: v.broker.NextID(), Message: msg}, nil)
	}
}
