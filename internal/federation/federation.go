// Package federation implements RabbitMQ's federation plugin: exchanges and
// queues whose policy names federation upstreams get links that bring the
// upstream's messages over AMQP 0-9-1, as rabbitmq_exchange_federation and
// rabbitmq_queue_federation do.
package federation

import (
	"encoding/json"
	"hash/fnv"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/rtparam"
)

// Manager runs the federation links of a broker.
type Manager struct {
	Broker *broker.Broker
	// AMQP serves the links' direct connections.
	AMQP *amqp.Server
	Log  *slog.Logger

	mu     sync.Mutex
	links  map[linkKey]*link
	status map[linkKey]*statusEntry
	// suffix is the A/B suffix of each exchange link's internal upstream
	// exchange, alternated on each start as rabbit_federation_db does.
	suffix map[linkKey]string

	dirtyMu sync.Mutex
	dirty   map[string]bool
	wake    chan struct{}
}

type linkKey struct {
	vhost    string
	kind     string // "exchange" or "queue"
	name     string
	upstream string
	// remote is the upstream exchange or queue name.
	remote string
}

// Register installs the federation parameter components and starts following
// the broker's topology.
func (m *Manager) Register() {
	m.links = map[linkKey]*link{}
	m.status = map[linkKey]*statusEntry{}
	m.suffix = map[linkKey]string{}
	m.dirty = map[string]bool{}
	m.wake = make(chan struct{}, 1)
	for _, c := range []string{ComponentFederation, ComponentUpstream, ComponentUpstreamSet} {
		m.Broker.RegisterParameterComponent(c, component{m, c})
	}
	m.Broker.Watch(m.onChange)
	m.Broker.OnSingletonsMoved(m.Start)
	go m.loop()
}

func (m *Manager) log() *slog.Logger {
	if m.Log == nil {
		return slog.Default()
	}
	return m.Log
}

func (m *Manager) onChange(c broker.Change) {
	switch c.Kind {
	case broker.BindingsChanged:
		m.mu.Lock()
		var ls []*link
		for k, l := range m.links {
			if k.vhost == c.VHost && k.kind == "exchange" && k.name == c.Name {
				ls = append(ls, l)
			}
		}
		m.mu.Unlock()
		for _, l := range ls {
			l.bindingsChanged()
		}
	case broker.ExchangeDeleted, broker.VHostDeleted:
		// RabbitMQ keeps the active suffix in the exchange's scratch
		// space, so it goes with the exchange.
		m.mu.Lock()
		for k := range m.suffix {
			if k.vhost == c.VHost && (c.Kind == broker.VHostDeleted || k.name == c.Name) {
				delete(m.suffix, k)
			}
		}
		m.mu.Unlock()
		m.changed(c.VHost)
	default:
		m.changed(c.VHost)
	}
}

// changed marks a vhost for reconciliation.
func (m *Manager) changed(vhost string) {
	m.dirtyMu.Lock()
	m.dirty[vhost] = true
	m.dirtyMu.Unlock()
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// Start reconciles every vhost, for the links of a restored broker.
func (m *Manager) Start() {
	for _, v := range m.Broker.VHosts() {
		m.changed(v.Name)
	}
}

func (m *Manager) loop() {
	for range m.wake {
		m.dirtyMu.Lock()
		vhosts := m.dirty
		m.dirty = map[string]bool{}
		m.dirtyMu.Unlock()
		for vh := range vhosts {
			m.reconcile(vh)
		}
	}
}

// upstream is an upstream resolved for one exchange or queue, as
// rabbit_federation_upstream:from_upstream_or_set builds it.
type upstream struct {
	Name           string
	URIs           []string
	Exchange       string
	Queue          string
	ConsumerTag    string
	Prefetch       int
	ReconnectDelay float64
	MaxHops        int64
	Expires        *int64
	MessageTTL     *int64
	TrustUserID    bool
	AckMode        string
	QueueType      string
	CleanupMode    string
	BindNowait     bool
}

// desired is a link the topology calls for.
type desired struct {
	up     upstream
	policy string
	// fingerprint changes when the link must restart.
	fingerprint string
}

func (m *Manager) reconcile(vhost string) {
	want := map[linkKey]desired{}
	// In a cluster one node runs the links.
	if v, ok := m.Broker.VHost(vhost); ok && m.Broker.RunsSingletons() {
		m.desiredLinks(v, want)
	}
	m.mu.Lock()
	var stop []*link
	for k, l := range m.links {
		if k.vhost != vhost {
			continue
		}
		if d, ok := want[k]; !ok || d.fingerprint != l.fingerprint {
			stop = append(stop, l)
			delete(m.links, k)
			if !ok {
				delete(m.status, k)
			}
		}
	}
	m.mu.Unlock()
	for _, l := range stop {
		l.stop()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]linkKey, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].name+"\x00"+keys[i].upstream < keys[j].name+"\x00"+keys[j].upstream
	})
	for _, k := range keys {
		if _, ok := m.links[k]; ok {
			continue
		}
		d := want[k]
		l := newLink(m, k, d)
		m.links[k] = l
		go l.run()
	}
}

// desiredLinks lists the links of a vhost's federated exchanges and queues.
func (m *Manager) desiredLinks(v *broker.VHost, want map[linkKey]desired) {
	for _, e := range v.Exchanges() {
		if e.Name == "" || e.Internal {
			continue
		}
		policy, def := v.PolicyDefinition("exchanges", e.Name, "")
		ups := m.upstreamsFor(v, def, e.Name)
		obj, _ := json.Marshal([]any{e.Type, e.Durable, e.AutoDelete, e.Internal, broker.ErlangTable(e.Args)})
		for _, u := range ups {
			k := linkKey{vhost: v.Name, kind: "exchange", name: e.Name, upstream: u.Name, remote: u.Exchange}
			want[k] = desired{up: u, policy: policy, fingerprint: fingerprint(u, policy, obj)}
		}
	}
	for _, q := range v.Queues() {
		if _, internal := q.Args["x-internal-purpose"]; internal {
			continue
		}
		qt := "classic"
		if s, ok := q.Args["x-queue-type"].(string); ok && s != "" {
			qt = s
		}
		policy, def := v.PolicyDefinition("queues", q.Name, qt)
		ups := m.upstreamsFor(v, def, q.Name)
		obj, _ := json.Marshal([]any{q.Durable, q.AutoDelete, broker.ErlangTable(q.Args)})
		for _, u := range ups {
			k := linkKey{vhost: v.Name, kind: "queue", name: q.Name, upstream: u.Name, remote: u.Queue}
			want[k] = desired{up: u, policy: policy, fingerprint: fingerprint(u, policy, obj)}
		}
	}
}

func fingerprint(u upstream, policy string, obj []byte) string {
	data, _ := json.Marshal(u)
	return string(data) + "\x00" + policy + "\x00" + string(obj)
}

// upstreamsFor resolves the upstreams of a policy definition for an object
// named name (rabbit_federation_upstream:for/1).
func (m *Manager) upstreamsFor(v *broker.VHost, def model.Table, name string) []upstream {
	var set []rtparam.Definition
	str := func(k string) (string, bool) { s, ok := def[k].(string); return s, ok }
	if u, ok := str(PolicyUpstream); ok {
		set = []rtparam.Definition{{Keys: []string{"upstream"}, Values: map[string]any{"upstream": u}}}
	} else if s, ok := str(PolicyUpstreamSet); ok {
		if s == "all" {
			for _, p := range v.Parameters(ComponentUpstream) {
				set = append(set, rtparam.Definition{Keys: []string{"upstream"}, Values: map[string]any{"upstream": p.Name}})
			}
		} else if raw, ok := v.Parameter(ComponentUpstreamSet, s); ok {
			var elems []json.RawMessage
			_ = json.Unmarshal(raw, &elems)
			for _, e := range elems {
				if d, err := rtparam.Parse(e); err == nil {
					set = append(set, d)
				}
			}
		}
	} else if pat, ok := str(PolicyUpstreamPattern); ok {
		re, err := regexp.Compile(pat)
		if err == nil {
			for _, p := range v.Parameters(ComponentUpstream) {
				if re.MatchString(p.Name) {
					set = append(set, rtparam.Definition{Keys: []string{"upstream"}, Values: map[string]any{"upstream": p.Name}})
				}
			}
		}
	} else {
		return nil
	}
	var out []upstream
	for _, elem := range set {
		uname := elem.Str("upstream", "")
		raw, ok := v.Parameter(ComponentUpstream, uname)
		if !ok {
			continue
		}
		u, err := rtparam.Parse(raw)
		if err != nil {
			continue
		}
		out = append(out, resolve(uname, elem, u, name))
	}
	return out
}

// resolve merges an upstream set element over its upstream (bget).
func resolve(uname string, elem, u rtparam.Definition, objName string) upstream {
	get := func(k string) (any, bool) {
		if v, ok := elem.Values[k]; ok && v != nil {
			return v, true
		}
		v, ok := u.Values[k]
		return v, ok && v != nil
	}
	str := func(k, def string) string {
		if v, ok := get(k); ok {
			if s, ok := v.(string); ok {
				return s
			}
		}
		return def
	}
	num := func(k string) (float64, bool) {
		if v, ok := get(k); ok {
			if n, ok := v.(json.Number); ok {
				f, err := n.Float64()
				return f, err == nil
			}
		}
		return 0, false
	}
	boolean := func(k string) bool { v, _ := get(k); b, _ := v.(bool); return b }
	up := upstream{
		Name: uname, Exchange: str("exchange", objName), Queue: str("queue", objName),
		ConsumerTag: str("consumer-tag", "federation-link-"+uname), Prefetch: 1000,
		ReconnectDelay: 5, MaxHops: 1, TrustUserID: boolean("trust-user-id"),
		AckMode: str("ack-mode", "on-confirm"), QueueType: str("queue-type", "classic"),
		CleanupMode: str("resource-cleanup-mode", "default"), BindNowait: boolean("bind-nowait"),
	}
	switch v, _ := get("uri"); x := v.(type) {
	case string:
		up.URIs = []string{x}
	case []any:
		for _, e := range x {
			if s, ok := e.(string); ok {
				up.URIs = append(up.URIs, s)
			}
		}
	}
	if f, ok := num("prefetch-count"); ok {
		up.Prefetch = int(f)
	}
	if f, ok := num("reconnect-delay"); ok {
		up.ReconnectDelay = max(0, f)
	}
	if v, ok := get("max-hops"); ok {
		up.MaxHops = normalizeMaxHops(v)
	}
	if f, ok := num("expires"); ok {
		n := int64(f)
		up.Expires = &n
	}
	if f, ok := num("message-ttl"); ok {
		n := int64(f)
		up.MessageTTL = &n
	}
	return up
}

func normalizeMaxHops(v any) int64 {
	n, ok := v.(json.Number)
	if !ok {
		return minMaxHops
	}
	if i, ok := rtparam.IsInteger(n); ok && i >= minMaxHops && i <= maxMaxHops {
		return i
	}
	f, err := n.Float64()
	switch {
	case err != nil:
		return minMaxHops
	case f > maxMaxHops:
		return maxMaxHops
	case f > minMaxHops:
		return int64(f)
	}
	return minMaxHops
}

// ---- status ----------------------------------------------------------------

type statusEntry struct {
	key         linkKey
	consumerTag string
	status      string
	localConn   string
	err         string
	uri         string
	at          time.Time
}

func (m *Manager) report(k linkKey, up upstream, uri, status, localConn, errText string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.links[k]; !ok {
		return
	}
	m.status[k] = &statusEntry{key: k, consumerTag: up.ConsumerTag, status: status, localConn: localConn,
		err: errText, uri: uri, at: time.Now()}
}

// linkID is a link's id: 8 hex digits of a hash of its key, like
// rabbit_federation_status:unique_id.
func linkID(k linkKey) string {
	h := fnv.New32a()
	for _, s := range []string{k.vhost, k.kind, k.name, k.upstream, k.remote} {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	s := strconv.FormatUint(uint64(h.Sum32()), 16)
	for len(s) < 8 {
		s = "0" + s
	}
	return s
}

// Status lists the links as rabbit_federation_mgmt reports them. With
// onlyDown, links that are running or starting are left out.
func (m *Manager) Status(node string, onlyDown bool) []map[string]any {
	m.mu.Lock()
	entries := slices.Collect(maps.Values(m.status))
	m.mu.Unlock()
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i].key, entries[j].key
		return a.vhost+"\x00"+a.name+"\x00"+a.upstream < b.vhost+"\x00"+b.name+"\x00"+b.upstream
	})
	out := []map[string]any{}
	for _, e := range entries {
		if onlyDown && (e.status == "running" || e.status == "starting") {
			continue
		}
		o := map[string]any{"node": node}
		if e.key.kind == "exchange" {
			o["exchange"], o["upstream_exchange"] = e.key.name, e.key.remote
		} else {
			o["queue"], o["upstream_queue"], o["consumer_tag"] = e.key.name, e.key.remote, e.consumerTag
		}
		o["type"], o["vhost"], o["upstream"], o["id"] = e.key.kind, e.key.vhost, e.key.upstream, linkID(e.key)
		o["status"] = e.status
		if e.status == "running" {
			o["local_connection"] = e.localConn
		} else if e.err != "" {
			o["error"] = e.err
		}
		o["uri"] = e.uri
		o["timestamp"] = e.at.Format("2006-01-02 15:04:05")
		out = append(out, o)
	}
	return out
}

// Restart restarts the link with an id in a vhost, and reports whether it
// exists.
func (m *Manager) Restart(vhost, id string) bool {
	m.mu.Lock()
	var target *link
	for k, l := range m.links {
		if k.vhost == vhost && linkID(k) == id {
			target = l
		}
	}
	m.mu.Unlock()
	if target == nil {
		return false
	}
	target.restart()
	return true
}

// Exists reports whether a link has a status, for the management API.
func (m *Manager) Exists(vhost, id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.status {
		if k.vhost == vhost && linkID(k) == id {
			return true
		}
	}
	return false
}
