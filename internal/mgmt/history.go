package mgmt

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/broker"
)

// Server-side sample history, as RabbitMQ's management plugin keeps it: the
// counters and lengths behind the *_details objects are sampled every five
// seconds, and a request with lengths_age/lengths_incr, msg_rates_age/
// msg_rates_incr or data_rates_age/data_rates_incr gets "samples", "avg"
// and "avg_rate" in those objects.
//
// A series keeps only the points where its value changed, so idle objects
// cost one point. Points are kept as RabbitMQ's default retention policies
// keep samples: global series (the overview and vhosts) every 5 seconds for
// 605 seconds, every minute for an hour, every 10 minutes for 8 hours and
// every 30 minutes for a day; basic series (queues, exchanges and
// connections) every 5 seconds for 605 seconds and every minute for an
// hour.

const sampleInterval = 5 * time.Second

type retention struct{ age, incr int64 }

var (
	globalPolicy = []retention{{605, 5}, {3660, 60}, {29400, 600}, {86400, 1800}}
	basicPolicy  = []retention{{605, 5}, {3600, 60}}
)

// seriesKey is the hidden key of a *_details object that names its series;
// writeJSON removes it.
const seriesKey = "\x00series"

type point struct {
	t int64 // unix seconds
	v uint64
}

type series struct {
	policy []retention
	pts    []point
	seen   int64 // last sampled
}

type history struct {
	once   sync.Once
	mu     sync.Mutex
	series map[string]*series
	pruned int64
}

func (h *history) record(key string, policy []retention, t int64, v uint64) {
	s := h.series[key]
	if s == nil {
		s = &series{policy: policy}
		h.series[key] = s
	}
	if n := len(s.pts); n == 0 || s.pts[n-1].v != v {
		s.pts = append(s.pts, point{t, v})
	}
	s.seen = t
}

// prune drops the series of objects that are gone and thins old points to
// the policies' increments.
func (h *history) prune(now int64) {
	for k, s := range h.series {
		maxAge := s.policy[len(s.policy)-1].age
		if now-s.seen > 2*int64(sampleInterval/time.Second) {
			delete(h.series, k) // not sampled any more: the object is gone
			continue
		}
		kept := s.pts[:0]
		for i, p := range s.pts {
			age := now - p.t
			if age > maxAge {
				// Keep the last point before the window: it holds the value
				// at its start.
				if i+1 < len(s.pts) && now-s.pts[i+1].t > maxAge {
					continue
				}
				kept = append(kept, p)
				continue
			}
			incr := s.policy[0].incr
			for _, r := range s.policy {
				if age <= r.age {
					incr = r.incr
					break
				}
			}
			// Within a bucket of the policy's increment, the last point
			// stands for the bucket.
			if incr > 5 && i+1 < len(s.pts) && s.pts[i+1].t/incr == p.t/incr && now-s.pts[i+1].t > s.policy[0].age {
				continue
			}
			kept = append(kept, p)
		}
		s.pts = kept
	}
}

// at is the series' value at time t: 0 before its first point.
func (s *series) at(t int64) uint64 {
	var v uint64
	for _, p := range s.pts {
		if p.t > t {
			break
		}
		v = p.v
	}
	return v
}

// startHistory starts sampling, once, when the management API is served.
func (s *Server) startHistory() {
	s.history.once.Do(func() {
		s.sample(time.Now().Unix() / 5 * 5)
		go func() {
			for {
				now := time.Now()
				next := now.Truncate(sampleInterval).Add(sampleInterval)
				time.Sleep(next.Sub(now))
				s.sample(next.Unix())
			}
		}()
	})
}

// sample records every series at time t.
func (s *Server) sample(t int64) {
	b := s.Broker
	type rec struct {
		key    string
		policy []retention
		v      uint64
	}
	var recs []rec
	add := func(prefix string, policy []retention, values map[string]uint64) {
		for k, v := range values {
			recs = append(recs, rec{prefix + "/" + k, policy, v})
		}
	}
	var ready, unacked int
	for _, v := range b.VHosts() {
		var vr, vu int
		var st broker.QueueStats
		for _, q := range v.Queues() {
			info := q.Info()
			a, u := q.Depth()
			vr += a
			vu += u
			st.Publish += info.Stats.Publish
			st.Deliver += info.Stats.Deliver
			st.Ack += info.Stats.Ack
			st.Redeliver += info.Stats.Redeliver
			add("q/"+v.Name+"/"+q.Name, basicPolicy, queueSeries(info))
		}
		ready += vr
		unacked += vu
		add("v/"+v.Name, globalPolicy, map[string]uint64{
			"messages": uint64(vr + vu), "ready": uint64(vr), "unacked": uint64(vu),
			"publish": st.Publish, "deliver_get": st.Deliver, "deliver": st.Deliver,
			"ack": st.Ack, "redeliver": st.Redeliver,
		})
		for _, e := range v.Exchanges() {
			if in, routed := e.PublishStats(); in > 0 || routed > 0 {
				add("x/"+v.Name+"/"+e.Name, basicPolicy, map[string]uint64{"publish_in": in, "publish_out": routed})
			}
		}
	}
	st := b.Stats()
	add("overview", globalPolicy, map[string]uint64{
		"messages": uint64(ready + unacked), "ready": uint64(ready), "unacked": uint64(unacked),
		"publish": st.Published.Load(), "deliver_get": st.Delivered.Load(),
		"deliver": st.Delivered.Load(), "ack": st.Acked.Load(),
	})
	for _, c := range b.Connections() {
		if c.Stats == nil {
			continue
		}
		io := c.Stats()
		add("c/"+c.Name(), basicPolicy, map[string]uint64{"recv_oct": io.RecvOct, "send_oct": io.SendOct})
	}
	h := &s.history
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.series == nil {
		h.series = map[string]*series{}
	}
	for _, r := range recs {
		h.record(r.key, r.policy, t, r.v)
	}
	if t-h.pruned >= 60 {
		h.prune(t)
		h.pruned = t
	}
}

// queueSeries are the sampled values of a queue.
func queueSeries(info broker.QueueInfo) map[string]uint64 {
	return map[string]uint64{
		"messages": uint64(info.Ready + info.Unacked), "ready": uint64(info.Ready), "unacked": uint64(info.Unacked),
		"publish": info.Stats.Publish, "deliver_get": info.Stats.Deliver, "deliver": info.Stats.Deliver,
		"ack": info.Stats.Ack, "redeliver": info.Stats.Redeliver,
	}
}

// detail is a *_details object: the rate, and the series it was taken from.
func (s *Server) detail(key string, value uint64) map[string]any {
	return map[string]any{"rate": s.rates.rate(key, value), seriesKey: key}
}

// ---- requests ------------------------------------------------------------------

// histParams are a request's sample ranges by kind: lengths, msg_rates and
// data_rates.
type histParams map[string]retention

func parseHistParams(r *http.Request) histParams {
	var p histParams
	q := r.URL.Query()
	for _, kind := range []string{"lengths", "msg_rates", "data_rates"} {
		age, err1 := strconv.ParseInt(q.Get(kind+"_age"), 10, 64)
		incr, err2 := strconv.ParseInt(q.Get(kind+"_incr"), 10, 64)
		if err1 != nil || err2 != nil || age <= 0 || incr <= 0 {
			continue
		}
		if age/incr > 1000 {
			incr = age / 1000
		}
		if p == nil {
			p = histParams{}
		}
		p[kind] = retention{age, incr}
	}
	return p
}

// histWriter carries a request's sample ranges to writeJSON.
type histWriter struct {
	http.ResponseWriter
	s      *Server
	params histParams
}

// stripDetails removes the series keys from a response that asked for no
// samples.
func stripDetails(v any) { (*Server)(nil).expandDetails(v, nil, 0) }

// seriesKind is the kind of sample range that applies to a series.
func seriesKind(key string) string {
	switch key[strings.LastIndexByte(key, '/')+1:] {
	case "messages", "ready", "unacked":
		return "lengths"
	case "recv_oct", "send_oct":
		return "data_rates"
	}
	return "msg_rates"
}

// expandDetails walks a response: *_details objects lose their series key
// and, for the ranges the request asked for, get their samples.
func (s *Server) expandDetails(v any, p histParams, now int64) {
	switch x := v.(type) {
	case map[string]any:
		if key, ok := x[seriesKey].(string); ok {
			delete(x, seriesKey)
			if r, ok := p[seriesKind(key)]; ok {
				s.addSamples(x, key, r, now)
			}
			return
		}
		for _, e := range x {
			s.expandDetails(e, p, now)
		}
	case []map[string]any:
		for _, e := range x {
			s.expandDetails(e, p, now)
		}
	case []any:
		for _, e := range x {
			s.expandDetails(e, p, now)
		}
	}
}

func (s *Server) addSamples(d map[string]any, key string, r retention, now int64) {
	h := &s.history
	h.mu.Lock()
	ser := h.series[key]
	end := now / r.incr * r.incr
	n := int(r.age/r.incr) + 1
	samples := make([]map[string]any, 0, n)
	var sum float64
	var newest, oldest uint64
	for i := range n {
		t := end - int64(i)*r.incr
		var v uint64
		if ser != nil {
			v = ser.at(t)
		}
		if i == 0 {
			newest = v
		}
		oldest = v
		sum += float64(v)
		samples = append(samples, map[string]any{"sample": v, "timestamp": t * 1000})
	}
	h.mu.Unlock()
	d["samples"] = samples
	d["avg"] = sum / float64(n)
	d["avg_rate"] = (float64(newest) - float64(oldest)) / float64(r.age)
}
