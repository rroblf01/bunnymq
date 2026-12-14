package broker

import "sync"

// ChangeKind says what a Change is about.
type ChangeKind int

// The changes a watcher is told about.
const (
	ExchangeChanged ChangeKind = iota // declared, or its policy may have changed
	ExchangeDeleted
	QueueChanged // declared, or its policy may have changed
	QueueDeleted
	BindingsChanged // a binding whose source is the exchange Name changed
	PoliciesChanged // the policies of the vhost changed
	VHostDeleted
)

// Change describes a change to the topology of a vhost, for plugins that
// follow it as RabbitMQ's exchange and queue decorators do.
type Change struct {
	Kind  ChangeKind
	VHost string
	Name  string
}

type watchList struct {
	mu  sync.RWMutex
	fns []func(Change)
}

// Watch registers fn to be called, synchronously and without broker locks
// held, after each topology change. fn must not block.
func (b *Broker) Watch(fn func(Change)) {
	b.watchers.mu.Lock()
	defer b.watchers.mu.Unlock()
	b.watchers.fns = append(b.watchers.fns, fn)
}

func (b *Broker) notifyChange(c Change) {
	b.watchers.mu.RLock()
	fns := b.watchers.fns
	b.watchers.mu.RUnlock()
	for _, fn := range fns {
		fn(c)
	}
}
