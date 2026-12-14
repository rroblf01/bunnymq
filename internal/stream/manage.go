package stream

import (
	"sort"
	"strconv"
	"strings"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// createArgs maps Create's arguments to queue arguments, as RabbitMQ's
// stream manager does: unknown keys are ignored, and a number that does not
// parse crashes the connection there (ok is false).
func createArgs(m map[string]string) (args model.Table, code uint16, ok bool) {
	args = model.Table{"x-queue-type": "stream"}
	for k, v := range m {
		switch k {
		case "max-length-bytes", "stream-max-segment-size-bytes", "initial-cluster-size", "stream-filter-size-bytes":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return nil, 0, false
			}
			args["x-"+k] = n
		case "max-age":
			args["x-max-age"] = v
		case "queue-leader-locator":
			switch v {
			case "client-local", "balanced", "random", "least-leaders":
			default:
				return nil, codePreconditionFailed, true
			}
			args["x-queue-leader-locator"] = v
		}
	}
	return args, codeOK, true
}

func cloneTable(t model.Table) model.Table {
	out := make(model.Table, len(t))
	for k, v := range t {
		out[k] = v
	}
	return out
}

func validStreamName(name string) bool {
	return name != "" && !strings.HasPrefix(name, "amq.")
}

func errorCode(err *broker.Error) uint16 {
	if err.Code == broker.CodeAccessRefused {
		return codeAccessRefused
	}
	return codePreconditionFailed
}

func (c *conn) create(corr uint32, r *reader) bool {
	name := r.str()
	args, code, ok := createArgs(r.optStrMap())
	if r.bad {
		return true // dispatch reports the frame
	}
	if !ok {
		c.close()
		return false
	}
	c.respond(cmdCreate, corr, c.declareStream(name, args, code))
	return true
}

// declareStream creates a stream and returns the response code.
func (c *conn) declareStream(name string, args model.Table, code uint16) uint16 {
	switch {
	case code != codeOK:
		return code
	case !validStreamName(name):
		return codePreconditionFailed
	case !c.allowed("queue", name, "configure"):
		return codeAccessRefused
	}
	if q, exists := c.v.Queue(name); exists {
		if q.IsStream() {
			return codeStreamAlreadyExists
		}
		return codePreconditionFailed
	}
	if _, err := c.v.As(c.user).DeclareQueue(name, false, true, false, false, args, ""); err != nil {
		return errorCode(err)
	}
	return codeOK
}

func (c *conn) deleteStream(corr uint32, r *reader) {
	name := r.str()
	if _, ok := c.stream(name); !ok {
		c.respond(cmdDelete, corr, codeStreamDoesNotExist)
		return
	}
	if !c.allowed("queue", name, "configure") {
		c.respond(cmdDelete, corr, codeAccessRefused)
		return
	}
	if err := c.v.As(c.user).DeleteQueue(name, false, false); err != nil {
		c.respond(cmdDelete, corr, codeStreamDoesNotExist)
		return
	}
	c.respond(cmdDelete, corr, codeOK)
}

// metadata returns the broker and the leader of each stream: this broker,
// reference 0, without replicas.
func (c *conn) metadata(corr uint32, r *reader) {
	names := r.strs()
	found := make([]bool, len(names))
	any := false
	for i, n := range names {
		if _, ok := c.stream(n); ok {
			found[i], any = true, true
		}
	}
	w := reply(cmdMetadata, corr)
	if any {
		w.u32(1)
		w.u16(0)
		w.str(c.srv.advertisedHost())
		w.u32(uint32(c.srv.advertisedPort()))
	} else {
		w.u32(0)
	}
	w.u32(uint32(len(names)))
	for i, n := range names {
		w.str(n)
		if found[i] {
			w.u16(codeOK)
			w.u16(0)
		} else {
			w.u16(codeStreamDoesNotExist)
			w.u16(0xffff)
		}
		w.u32(0) // replicas
	}
	c.send(w.bytesOut())
}

func (c *conn) streamStats(corr uint32, r *reader) {
	name := r.str()
	w := reply(cmdStreamStats, corr)
	q, ok := c.stream(name)
	if !ok {
		w.u16(codeStreamDoesNotExist)
		w.u32(0)
		c.send(w.bytesOut())
		return
	}
	if !c.allowed("queue", name, "read") {
		w.u16(codeAccessRefused)
		w.u32(0)
		c.send(w.bytesOut())
		return
	}
	first, last, offset := q.StreamLog().ChunkStats()
	w.u16(codeOK)
	stats := []struct {
		k string
		v int64
	}{{"committed_chunk_id", last}, {"committed_offset", offset}, {"first_chunk_id", first}, {"last_chunk_id", last}}
	w.u32(uint32(len(stats)))
	for _, s := range stats {
		w.str(s.k)
		w.u64(uint64(s.v))
	}
	c.send(w.bytesOut())
}

// partitions returns the queues bound to a super stream exchange, ordered by
// their x-stream-partition-order binding argument.
func partitions(v *broker.VHost, exchange string) ([]string, bool) {
	ex, ok := v.Exchange(exchange)
	if !ok {
		return nil, false
	}
	type part struct {
		name  string
		order int64
	}
	var parts []part
	for _, b := range ex.Bindings() {
		if b.DestinationType != "queue" {
			continue
		}
		order, _ := wholeNumber(b.Args["x-stream-partition-order"])
		parts = append(parts, part{b.Destination, order})
	}
	sort.SliceStable(parts, func(i, j int) bool { return parts[i].order < parts[j].order })
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		out = append(out, p.name)
	}
	return out, true
}

func wholeNumber(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		return int64(x), true
	case float64:
		return int64(x), true
	}
	return 0, false
}

func (c *conn) partitions(corr uint32, r *reader) {
	name := r.str()
	w := reply(cmdPartitions, corr)
	list, ok := partitions(c.v, name)
	switch {
	case !ok:
		w.u16(codeStreamDoesNotExist)
	case !c.allowed("queue", name, "read"):
		w.u16(codeAccessRefused)
		list = nil
	default:
		w.u16(codeOK)
	}
	w.strs(list)
	c.send(w.bytesOut())
}

func (c *conn) route(corr uint32, r *reader) {
	key, name := r.str(), r.str()
	w := reply(cmdRoute, corr)
	queues, err := c.v.Route(name, key)
	var list []string
	switch {
	case err != nil:
		w.u16(codeStreamDoesNotExist)
	case !c.allowed("queue", name, "read"):
		w.u16(codeAccessRefused)
	default:
		w.u16(codeOK)
		for _, q := range queues {
			list = append(list, q.Name)
		}
	}
	w.strs(list)
	c.send(w.bytesOut())
}

func (c *conn) createSuperStream(corr uint32, r *reader) bool {
	name := r.str()
	parts, keys := r.strs(), r.strs()
	args, code, ok := createArgs(r.optStrMap())
	if r.bad {
		return true
	}
	if !ok {
		c.close()
		return false
	}
	c.respond(cmdCreateSuperStream, corr, c.declareSuperStream(name, parts, keys, args, code))
	return true
}

// declareSuperStream creates the partitions of a super stream, its direct
// exchange (x-super-stream) and the bindings, as RabbitMQ does.
func (c *conn) declareSuperStream(name string, parts, keys []string, args model.Table, code uint16) uint16 {
	if code != codeOK {
		return code
	}
	if !validStreamName(name) || len(parts) != len(keys) {
		return codePreconditionFailed
	}
	for _, p := range parts {
		if !validStreamName(p) {
			return codePreconditionFailed
		}
	}
	if _, exists := c.v.Exchange(name); exists {
		return codeStreamAlreadyExists
	}
	for _, p := range parts {
		if _, exists := c.v.Queue(p); exists {
			return codeStreamAlreadyExists
		}
	}
	if !c.allowed("exchange", name, "configure") || !c.allowed("exchange", name, "write") {
		return codeAccessRefused
	}
	for _, p := range parts {
		if !c.allowed("queue", p, "configure") || !c.allowed("queue", p, "write") {
			return codeAccessRefused
		}
	}
	if _, ok := args["x-queue-leader-locator"]; !ok {
		args["x-queue-leader-locator"] = "balanced"
	}
	for _, p := range parts {
		if _, err := c.v.As(c.user).DeclareQueue(p, false, true, false, false, cloneTable(args), ""); err != nil {
			return errorCode(err)
		}
	}
	if _, err := c.v.As(c.user).DeclareExchange(name, "direct", false, true, false, false, model.Table{"x-super-stream": true}); err != nil {
		return errorCode(err)
	}
	for i, p := range parts {
		if err := c.v.As(c.user).BindQueue(p, name, keys[i], model.Table{"x-stream-partition-order": int64(i)}); err != nil {
			return errorCode(err)
		}
	}
	return codeOK
}

func (c *conn) deleteSuperStream(corr uint32, r *reader) {
	name := r.str()
	parts, ok := partitions(c.v, name)
	if !ok {
		c.respond(cmdDeleteSuperStream, corr, codeStreamDoesNotExist)
		return
	}
	if !c.allowed("exchange", name, "configure") {
		c.respond(cmdDeleteSuperStream, corr, codeAccessRefused)
		return
	}
	for _, p := range parts {
		if !c.allowed("queue", p, "configure") {
			c.respond(cmdDeleteSuperStream, corr, codeAccessRefused)
			return
		}
	}
	_ = c.v.As(c.user).DeleteExchange(name, false)
	for _, p := range parts {
		if _, ok := c.stream(p); ok {
			_ = c.v.As(c.user).DeleteQueue(p, false, false)
		}
	}
	c.respond(cmdDeleteSuperStream, corr, codeOK)
}
