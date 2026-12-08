package broker

import (
	"log/slog"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Like RabbitMQ's classic queues, a queue keeps only the head of its backlog
// in memory. A message published beyond the window is paged out: a
// persistent message on a durable queue is already in the message store, so
// only its in-memory copy is released; any other message is written to the
// store first, flagged so it is not recovered after a restart (non-durable
// queues get a temporary store for this). Entries stay in the queue with a
// nil Message and are read back in batches as they reach the head.
//
// Priority queues are not paged: inserting a message needs the priority of
// the ones already queued.
const (
	pageWindow      = 2048    // ready messages kept in memory per queue
	pageWindowBytes = 8 << 20 // and at most this many bytes of their bodies
	pageInCount     = 1024    // messages read back at once
	pageInBytes     = 4 << 20 // and at most this many bytes
)

func (q *Queue) shouldPageLocked(size int64) bool {
	if q.Opts.MaxPriority > 0 {
		return false
	}
	return q.resident >= pageWindow || q.residentBytes+size > pageWindowBytes
}

// pageOutLocked releases the message of e, writing it to the store first
// when it is not there. On a write error the message stays in memory.
func (q *Queue) pageOutLocked(e *model.Entry) {
	if e.Loc == 0 {
		if q.log == nil {
			log, err := q.VHost.broker.store.OpenPaging()
			if err != nil {
				slog.Warn("cannot create paging store; keeping messages in memory", "queue", q.Name, "error", err)
				q.resident++
				q.residentBytes += int64(e.Size)
				return
			}
			q.log, q.tempLog = log, true
		}
		loc, err := q.log.AppendPaged(*e)
		if err != nil {
			q.resident++
			q.residentBytes += int64(e.Size)
			return
		}
		e.Loc = loc
	}
	e.Message = nil
	q.paged++
	q.pagedBytes += int64(e.Size)
}

// headReadyLocked reports whether the queue has a ready message, reading the
// head back from disk when it is paged out.
func (q *Queue) headReadyLocked() bool {
	for q.readyLenLocked() > 0 {
		if q.entries[q.head].Message != nil || q.pageInLocked() {
			return true
		}
		// The stored record cannot be read (disk corruption): drop it rather
		// than block the queue.
		e := q.entries[q.head]
		slog.Error("dropping a message that cannot be read from disk", "queue", q.Name, "vhost", q.VHost.Name, "id", e.ID)
		q.entries[q.head] = model.Entry{}
		q.head++
		q.bytes -= int64(e.Size)
		q.paged--
		q.pagedBytes -= int64(e.Size)
		if q.log != nil {
			q.log.Ack(e.Loc)
		}
	}
	return false
}

// pageInLocked reads back the paged-out entries at the head of the queue, up
// to pageInCount messages or pageInBytes. It reports whether the head entry
// is now in memory.
func (q *Queue) pageInLocked() bool {
	if q.log == nil {
		return false
	}
	var locs []uint64
	var bytes int64
	end := q.head
	for end < len(q.entries) && len(locs) < pageInCount && (bytes < pageInBytes || len(locs) == 0) {
		e := &q.entries[end]
		if e.Message != nil {
			break
		}
		locs = append(locs, e.Loc)
		bytes += int64(e.Size)
		end++
	}
	msgs, err := q.log.Read(locs)
	if err != nil {
		if len(locs) == 1 {
			return false
		}
		// Retry the head alone so one bad record does not take the batch.
		end = q.head + 1
		if msgs, err = q.log.Read(locs[:1]); err != nil {
			return false
		}
	}
	for i := q.head; i < end; i++ {
		e := &q.entries[i]
		e.Message = msgs[i-q.head]
		q.paged--
		q.pagedBytes -= int64(e.Size)
		q.resident++
		q.residentBytes += int64(e.Size)
	}
	return true
}
