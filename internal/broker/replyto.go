package broker

import (
	"crypto/rand"
	"encoding/base64"
	"strings"

	"github.com/rroblf01/bunnymq/internal/model"
)

// ReplyToQueue is the pseudo-queue of direct reply-to: a client consumes from
// it in no-ack mode and publishes requests with this reply_to; the broker
// rewrites reply_to into an address that routes replies straight to that
// consumer, without a queue.
const ReplyToQueue = "amq.rabbitmq.reply-to"

const replyToPrefix = ReplyToQueue + "."

// ReplySink receives the replies sent to a direct reply-to address.
type ReplySink interface {
	// DeliverReply delivers msg to the reply consumer and reports whether it
	// still had one.
	DeliverReply(msg *model.Message) bool
}

// RegisterReplyTo registers the sink of a channel that consumes from
// ReplyToQueue and returns its address prefix: replies are published to the
// default exchange with routing key prefix + "." + a per-consumer key.
func (v *VHost) RegisterReplyTo(sink ReplySink) string {
	id := randomToken(12)
	v.replies.Store(id, sink)
	return replyToPrefix + id
}

// UnregisterReplyTo forgets an address prefix returned by RegisterReplyTo.
func (v *VHost) UnregisterReplyTo(prefix string) {
	v.replies.Delete(strings.TrimPrefix(prefix, replyToPrefix))
}

// ReplyTo returns the sink a direct reply-to address routes to.
func (v *VHost) ReplyTo(address string) (ReplySink, bool) {
	rest, ok := strings.CutPrefix(address, replyToPrefix)
	if !ok {
		return nil, false
	}
	id, _, ok := strings.Cut(rest, ".")
	if !ok {
		return nil, false
	}
	s, ok := v.replies.Load(id)
	if !ok {
		return nil, false
	}
	return s.(ReplySink), true
}

// IsReplyTo reports whether a queue name belongs to direct reply-to.
func IsReplyTo(name string) bool {
	return name == ReplyToQueue || strings.HasPrefix(name, replyToPrefix)
}

// NewReplyKey returns the random suffix of a reply consumer's address.
func NewReplyKey() string { return randomToken(16) }

func randomToken(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}
