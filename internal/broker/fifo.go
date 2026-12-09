package broker

import "github.com/rroblf01/bunnymq/internal/model"

// fifo is a queue of entries backed by a slice whose consumed prefix is
// reclaimed as the head advances.
type fifo struct {
	entries []model.Entry
	head    int
}

func (f *fifo) len() int { return len(f.entries) - f.head }

func (f *fifo) push(e model.Entry) { f.entries = append(f.entries, e) }

// pushFront puts an entry back at the head.
func (f *fifo) pushFront(e model.Entry) {
	if f.head > 0 {
		f.head--
		f.entries[f.head] = e
		return
	}
	f.entries = append([]model.Entry{e}, f.entries...)
}

// front returns the head entry; the fifo must not be empty.
func (f *fifo) front() *model.Entry { return &f.entries[f.head] }

// pop removes the head entry; the fifo must not be empty.
func (f *fifo) pop() model.Entry {
	e := f.entries[f.head]
	f.entries[f.head] = model.Entry{} // drop the reference for the GC
	f.head++
	if f.head == len(f.entries) {
		f.entries, f.head = f.entries[:0], 0
	} else if f.head > 64 && f.head*2 >= len(f.entries) {
		f.entries = append([]model.Entry(nil), f.entries[f.head:]...)
		f.head = 0
	}
	return e
}

// ready returns the entries still queued, oldest first.
func (f *fifo) ready() []model.Entry { return f.entries[f.head:] }

func (f *fifo) reset() { f.entries, f.head = nil, 0 }
