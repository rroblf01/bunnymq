package mgmt

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
)

// access is the tag a route needs, following RabbitMQ's management model.
type access int

const (
	// accessManagement allows any user with a management tag. Routes with a
	// {vhost} segment also need access to that vhost.
	accessManagement access = iota
	// accessMonitoring needs monitoring or administrator.
	accessMonitoring
	// accessPolicymaker needs policymaker or administrator.
	accessPolicymaker
	// accessAdmin needs administrator.
	accessAdmin
)

type route struct {
	method  string
	segs    []string
	access  access
	handler http.HandlerFunc
}

// router matches /api/ paths segment by segment on the escaped path, so a
// vhost or object name may contain an encoded slash (%2F is the default vhost).
// net/http's ServeMux decodes %2F before matching, which RabbitMQ clients rely
// on not happening.
type router struct {
	s      *Server
	routes []route
}

func (rt *router) handle(method, pattern string, a access, h http.HandlerFunc) {
	rt.routes = append(rt.routes, route{method: method, segs: strings.Split(pattern, "/"), access: a, handler: h})
}

func splitEscaped(escaped string) ([]string, bool) {
	escaped = strings.TrimSuffix(escaped, "/")
	if escaped == "" {
		return nil, true
	}
	parts := strings.Split(escaped, "/")
	for i, p := range parts {
		v, err := url.PathUnescape(p)
		if err != nil {
			return nil, false
		}
		parts[i] = v
	}
	return parts, true
}

func (rt *router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if params := parseHistParams(r); params != nil {
		w = &histWriter{ResponseWriter: w, s: rt.s, params: params}
	}
	parts, ok := splitEscaped(strings.TrimPrefix(r.URL.EscapedPath(), "/api/"))
	if !ok {
		notFound(w)
		return
	}
	pathMatched := false
	for _, rte := range rt.routes {
		params, ok := matchSegs(rte.segs, parts)
		if !ok {
			continue
		}
		pathMatched = true
		if rte.method != r.Method && !(rte.method == http.MethodGet && r.Method == http.MethodHead) {
			continue
		}
		for k, v := range params {
			r.SetPathValue(k, v)
		}
		user := currentUser(r)
		if !rt.s.allowed(user, rte.access, r, params) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "not_authorized", "reason": "Not authorised"})
			return
		}
		rte.handler(w, r)
		return
	}
	if pathMatched {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method_not_allowed", "reason": "Method Not Allowed"})
		return
	}
	notFound(w)
}

func matchSegs(pattern, parts []string) (map[string]string, bool) {
	if len(pattern) != len(parts) {
		return nil, false
	}
	var params map[string]string
	for i, p := range pattern {
		if strings.HasPrefix(p, "{") && strings.HasSuffix(p, "}") {
			if params == nil {
				params = map[string]string{}
			}
			params[p[1:len(p)-1]] = parts[i]
			continue
		}
		if p != parts[i] {
			return nil, false
		}
	}
	return params, true
}

func currentUser(r *http.Request) string {
	u, _ := r.Context().Value(userKey).(string)
	return u
}

// actor names the request's user in the event exchange's
// user_who_performed_action, as RabbitMQ does: the command line tools are
// rmq-cli.
func actor(r *http.Request) string {
	if u := currentUser(r); u != CLIUser {
		return u
	}
	return "rmq-cli"
}

// allowed applies the route's tag requirement and, for routes scoped to a
// vhost, RabbitMQ's vhost access rule: monitoring users may read every vhost,
// other users need permissions on it.
func (s *Server) allowed(user string, a access, r *http.Request, params map[string]string) bool {
	if s.isAdmin(user) {
		return true
	}
	au := s.Broker.Auth()
	switch a {
	case accessAdmin:
		return false
	case accessMonitoring:
		if !au.HasTag(user, auth.TagMonitoring) {
			return false
		}
	case accessPolicymaker:
		if !au.HasTag(user, auth.TagPolicymaker) {
			return false
		}
	}
	vhost, scoped := params["vhost"]
	if !scoped {
		return true
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return s.canSeeVHost(r, user, vhost)
	}
	return au.HasVHostFrom(user, vhost, remoteAddr(r.RemoteAddr), nil)
}

// canSeeVHost reports whether the user may read objects in a vhost.
func (s *Server) canSeeVHost(r *http.Request, user, vhost string) bool {
	return s.isAdmin(user) || s.Broker.Auth().HasTag(user, auth.TagMonitoring) ||
		s.Broker.Auth().HasVHostFrom(user, vhost, remoteAddr(r.RemoteAddr), nil)
}

// seesAllConnections reports whether the user may list other users'
// connections, channels and consumers.
func (s *Server) seesAllConnections(user string) bool {
	return s.isAdmin(user) || s.Broker.Auth().HasTag(user, auth.TagMonitoring)
}

// visibleVHosts returns the vhosts a request may read, optionally restricted
// to the {vhost} path segment. ok is false when that vhost does not exist.
func (s *Server) visibleVHosts(r *http.Request) ([]*broker.VHost, bool) {
	user := currentUser(r)
	if name := r.PathValue("vhost"); name != "" {
		v, ok := s.Broker.VHost(name)
		if !ok {
			return nil, false
		}
		return []*broker.VHost{v}, true
	}
	var out []*broker.VHost
	for _, v := range s.Broker.VHosts() {
		if s.canSeeVHost(r, user, v.Name) {
			out = append(out, v)
		}
	}
	return out, true
}

func notFound(w http.ResponseWriter) {
	writeJSON(w, http.StatusNotFound, map[string]any{"error": "Object Not Found", "reason": "Not Found"})
}

func badRequest(w http.ResponseWriter, reason string) {
	writeJSON(w, http.StatusBadRequest, map[string]any{"error": "bad_request", "reason": reason})
}

// brokerError maps an AMQP-level error to the status RabbitMQ's management
// API uses: missing objects are 404, refused operations 401 and everything
// else (inequivalent arguments, precondition failures) 400.
func brokerError(w http.ResponseWriter, err *broker.Error) {
	switch err.Code {
	case broker.CodeNotFound:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not_found", "reason": err.Text})
	case broker.CodeAccessRefused:
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "not_authorised", "reason": err.Text})
	default:
		badRequest(w, err.Text)
	}
}

// readBody decodes an optional JSON request body into v.
func readBody(r *http.Request, v any) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.UseNumber()
	return dec.Decode(v)
}

// writeList writes a list endpoint's items with RabbitMQ's query options:
// name/use_regex filtering, sort/sort_reverse, columns and pagination
// (page/page_size), which wraps the result in a paging envelope.
func writeList(w http.ResponseWriter, r *http.Request, items []map[string]any) {
	q := r.URL.Query()
	total := len(items)
	if name := q.Get("name"); name != "" {
		match := func(s string) bool { return strings.Contains(s, name) }
		if q.Get("use_regex") == "true" {
			re, err := regexp.Compile(name)
			if err != nil {
				badRequest(w, "invalid regular expression: "+err.Error())
				return
			}
			match = re.MatchString
		}
		filtered := items[:0:0]
		for _, it := range items {
			if n, _ := it["name"].(string); match(n) {
				filtered = append(filtered, it)
			}
		}
		items = filtered
	}
	sortItems(items, q.Get("sort"), q.Get("sort_reverse") == "true")
	if cols := q.Get("columns"); cols != "" {
		items = pickColumns(items, strings.Split(cols, ","))
	}
	if q.Get("page") == "" {
		writeJSON(w, http.StatusOK, items)
		return
	}
	page, err := strconv.Atoi(q.Get("page"))
	if err != nil || page < 1 {
		badRequest(w, "page must be a positive integer")
		return
	}
	size := 100
	if ps := q.Get("page_size"); ps != "" {
		size, err = strconv.Atoi(ps)
		if err != nil || size < 1 || size > 500 {
			badRequest(w, "page_size must be between 1 and 500")
			return
		}
	}
	pageCount := (len(items) + size - 1) / size
	if page > pageCount && !(page == 1 && len(items) == 0) {
		badRequest(w, "page_out_of_range")
		return
	}
	start := (page - 1) * size
	end := min(start+size, len(items))
	pageItems := items[start:end]
	writeJSON(w, http.StatusOK, map[string]any{
		"filtered_count": len(items), "item_count": len(pageItems), "items": pageItems,
		"page": page, "page_count": pageCount, "page_size": size, "total_count": total,
	})
}

func lookup(item map[string]any, path string) any {
	var cur any = item
	for _, key := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[key]
	}
	return cur
}

func sortItems(items []map[string]any, key string, reverse bool) {
	less := func(a, b map[string]any) bool {
		if key != "" {
			return compareValues(lookup(a, key), lookup(b, key)) < 0
		}
		if c := compareValues(a["vhost"], b["vhost"]); c != 0 {
			return c < 0
		}
		return compareValues(a["name"], b["name"]) < 0
	}
	sort.SliceStable(items, func(i, j int) bool {
		if reverse {
			return less(items[j], items[i])
		}
		return less(items[i], items[j])
	})
}

func compareValues(a, b any) int {
	fa, aNum := number(a)
	fb, bNum := number(b)
	if aNum && bNum {
		switch {
		case fa < fb:
			return -1
		case fa > fb:
			return 1
		}
		return 0
	}
	return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
}

func number(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint64:
		return float64(n), true
	case float64:
		return n, true
	}
	return 0, false
}

// pickColumns keeps only the requested (possibly dotted) columns.
func pickColumns(items []map[string]any, cols []string) []map[string]any {
	out := make([]map[string]any, len(items))
	for i, it := range items {
		row := map[string]any{}
		for _, col := range cols {
			col = strings.TrimSpace(col)
			v := lookup(it, col)
			if v == nil {
				continue
			}
			keys := strings.Split(col, ".")
			m := row
			for _, k := range keys[:len(keys)-1] {
				next, ok := m[k].(map[string]any)
				if !ok {
					next = map[string]any{}
					m[k] = next
				}
				m = next
			}
			m[keys[len(keys)-1]] = v
		}
		out[i] = row
	}
	return out
}

// rates turns cumulative counters into per-second rates like RabbitMQ's
// message_stats "*_details": each counter is sampled at most every
// rateInterval, lazily, so idle brokers do no background work.
type rates struct {
	mu      sync.Mutex
	samples map[string]rateSample
	pruned  time.Time
}

type rateSample struct {
	at    time.Time
	value uint64
	rate  float64
}

const rateInterval = 5 * time.Second

func (rs *rates) rate(key string, value uint64) float64 {
	now := time.Now()
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.samples == nil {
		rs.samples = map[string]rateSample{}
	}
	if now.Sub(rs.pruned) > 10*time.Minute {
		for k, s := range rs.samples {
			if now.Sub(s.at) > 10*time.Minute {
				delete(rs.samples, k)
			}
		}
		rs.pruned = now
	}
	s, ok := rs.samples[key]
	if !ok {
		rs.samples[key] = rateSample{at: now, value: value}
		return 0
	}
	if dt := now.Sub(s.at); dt >= rateInterval {
		r := 0.0
		if value >= s.value {
			r = float64(value-s.value) / dt.Seconds()
		}
		rs.samples[key] = rateSample{at: now, value: value, rate: r}
		return r
	}
	return s.rate
}

// stats builds a RabbitMQ message_stats object with "<name>_details" rates.
func (s *Server) stats(prefix string, counters map[string]uint64) map[string]any {
	out := make(map[string]any, len(counters)*2)
	for name, v := range counters {
		out[name] = v
		out[name+"_details"] = s.detail(prefix+"/"+name, v)
	}
	return out
}
