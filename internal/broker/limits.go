package broker

import (
	"fmt"

	"github.com/rroblf01/bunnymq/internal/auth"
)

// Virtual host limits, as in RabbitMQ. A negative value means no limit.
const (
	LimitMaxConnections = "max-connections"
	LimitMaxQueues      = "max-queues"
)

// LimitError reports a connection refused by a vhost or user connection
// limit. Each protocol words it the way RabbitMQ does.
type LimitError struct {
	// User is true for a user limit, false for a vhost limit.
	User     bool
	Username string
	VHost    string
	Limit    int64
}

// Error returns the AMQP 0-9-1 explanation.
func (e *LimitError) Error() string {
	if e.User {
		return fmt.Sprintf("connection refused for user '%s': user connection limit (%d) is reached", e.Username, e.Limit)
	}
	return fmt.Sprintf("access to vhost '%s' refused for user '%s': connection limit (%d) is reached", e.VHost, e.Username, e.Limit)
}

// Limits returns a copy of the vhost limits.
func (v *VHost) Limits() map[string]int64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if len(v.limits) == 0 {
		return nil
	}
	out := make(map[string]int64, len(v.limits))
	for k, n := range v.limits {
		out[k] = n
	}
	return out
}

// SetLimits replaces the vhost limits and persists them.
func (v *VHost) SetLimits(limits map[string]int64) error {
	if limits == nil {
		limits = map[string]int64{}
	}
	return v.broker.exec(&command{Op: opLimits, VHost: v.Name, Limits: limits})
}

func applyLimits(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	m := make(map[string]int64, len(c.Limits))
	for k, n := range c.Limits {
		m[k] = n
	}
	v.mu.Lock()
	v.limits = m
	v.mu.Unlock()
	return b.save()
}

// SetLimit sets one vhost limit.
func (v *VHost) SetLimit(name string, value int64) error {
	l := v.Limits()
	if l == nil {
		l = map[string]int64{}
	}
	l[name] = value
	return v.SetLimits(l)
}

// ClearLimit removes one vhost limit.
func (v *VHost) ClearLimit(name string) error {
	l := v.Limits()
	if _, ok := l[name]; !ok {
		return nil
	}
	delete(l, name)
	return v.SetLimits(l)
}

// limitLocked returns a vhost limit when it is set and not negative.
func (v *VHost) limitLocked(name string) (int64, bool) {
	n, ok := v.limits[name]
	return n, ok && n >= 0
}

// queueLimitError is RabbitMQ's refusal of a queue beyond max-queues.
func queueLimitError(v *VHost, name string, limit int64) *Error {
	err := errf(CodePreconditionFail, "cannot declare queue '%s': queue limit in vhost '%s' (%d) is reached", name, v.Name, limit)
	err.LimitExceeded = true
	return err
}

// AdmitConnection registers a connection unless it would exceed the
// max-connections limit of its vhost or of its user, checked like RabbitMQ:
// the vhost limit first. Every protocol's connections count.
func (b *Broker) AdmitConnection(info ConnectionInfo) (uint64, *LimitError) {
	vhostLimit, hasVHostLimit := int64(0), false
	if v, ok := b.VHost(info.VHost); ok {
		v.mu.RLock()
		vhostLimit, hasVHostLimit = v.limitLocked(LimitMaxConnections)
		v.mu.RUnlock()
	}
	userLimit, hasUserLimit := int64(0), false
	if b.auth != nil {
		userLimit, hasUserLimit = b.auth.Limit(info.User, auth.LimitMaxConnections)
	}
	if !hasVHostLimit && !hasUserLimit {
		return b.RegisterConnection(info), nil
	}
	b.mu.Lock()
	var inVHost, ofUser int64
	for _, c := range b.conns {
		if c.VHost == info.VHost {
			inVHost++
		}
		if c.User == info.User {
			ofUser++
		}
	}
	if hasVHostLimit && inVHost >= vhostLimit {
		b.mu.Unlock()
		return 0, &LimitError{Username: info.User, VHost: info.VHost, Limit: vhostLimit}
	}
	if hasUserLimit && ofUser >= userLimit {
		b.mu.Unlock()
		return 0, &LimitError{User: true, Username: info.User, VHost: info.VHost, Limit: userLimit}
	}
	id := b.registerLocked(&info)
	b.mu.Unlock()
	b.stats.ConnectionsOpened.Add(1)
	return id, nil
}

// CheckUserConnections reports whether the user is at their max-connections
// limit. RabbitMQ checks it right after authentication, before vhost
// access; AdmitConnection checks it again atomically.
func (b *Broker) CheckUserConnections(user string) *LimitError {
	if b.auth == nil {
		return nil
	}
	limit, ok := b.auth.Limit(user, auth.LimitMaxConnections)
	if !ok {
		return nil
	}
	b.mu.RLock()
	var n int64
	for _, c := range b.conns {
		if c.User == user {
			n++
		}
	}
	b.mu.RUnlock()
	if n >= limit {
		return &LimitError{User: true, Username: user, Limit: limit}
	}
	return nil
}

// AdmitChannel counts a new AMQP 0-9-1 channel of a connection unless its
// user already has max-channels open across their connections. It returns
// RabbitMQ's explanation when the channel is refused.
func (b *Broker) AdmitChannel(connID uint64) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	c, ok := b.conns[connID]
	if !ok {
		return "", true
	}
	if b.auth != nil {
		if limit, has := b.auth.Limit(c.User, auth.LimitMaxChannels); has {
			var open int64
			for _, o := range b.conns {
				if o.User == c.User {
					open += int64(o.Channels)
				}
			}
			if open >= limit {
				return fmt.Sprintf("number of channels opened for user '%s' has reached the maximum allowed user limit of %d", c.User, limit), false
			}
		}
	}
	c.Channels++
	return "", true
}
