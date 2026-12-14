package broker

import "sync/atomic"

// durability counts the persisted copies of one publish that are not yet on
// disk. It starts with one reference held by the publisher, released once the
// message has been routed, so done runs exactly once, after every copy is
// durable.
type durability struct {
	n    atomic.Int32
	done func()
	// rejected, when set, is told that a queue of another node refused the
	// message, which is known only after routing.
	rejected func()
}

func newDurability(done func()) *durability {
	d := &durability{done: done}
	d.n.Store(1)
	return d
}

func (d *durability) add() { d.n.Add(1) }

func (d *durability) release() {
	if d.n.Add(-1) == 0 {
		d.done()
	}
}

// reject reports that a queue refused the message after routing.
func (d *durability) reject() {
	if d.rejected != nil {
		d.rejected()
	}
}
