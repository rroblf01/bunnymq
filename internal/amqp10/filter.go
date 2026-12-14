package amqp10

import (
	"bytes"
	"math"
	"strings"

	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// AMQP Filter Expressions (filtex-v1.0-wd09) as RabbitMQ 4.3 implements
// them: property filter expressions on the properties and the application
// properties of stream messages. A filter set is read the way RabbitMQ
// reads it: from its last filter to its first, keeping what parses, so the
// last of two filters on the same section wins; filters that do not parse
// are left out of the filter set the attach answers with.

const (
	descPropertiesFilter    = 0x173
	descAppPropertiesFilter = 0x174
	descSQLFilter           = 0x120
	maxFilterFields         = 16
)

// properties fields by name, with their index in the properties section.
var propertyFields = map[string]int{
	"message-id": 0, "user-id": 1, "to": 2, "subject": 3, "reply-to": 4, "correlation-id": 5,
	"content-type": 6, "content-encoding": 7, "absolute-expiry-time": 8, "creation-time": 9,
	"group-id": 10, "group-sequence": 11, "reply-to-group-id": 12,
}

type refKind int

const (
	refExact refKind = iota
	refPrefix
	refSuffix
	refNull
)

// refValue is a reference field value.
type refValue struct {
	kind refKind
	s    string // prefix or suffix
	v    any    // exact value, normalized
}

type propMatch struct {
	index int    // properties section field
	key   string // application property
	ref   refValue
}

// propFilter is a parsed property filter expression on one section.
type propFilter struct {
	app    bool
	fields []propMatch
}

// filterSet is what a source's filter set amounts to.
type filterSet struct {
	effective orderedMap
	props     []propFilter
	sql       *sqlNode
}

// filtering reports whether the set filters messages.
func (fs filterSet) filtering() bool { return len(fs.props) > 0 || fs.sql != nil }

// parseFilterSet reads a source's filter set (decoded in order).
func parseFilterSet(set orderedMap) filterSet {
	var fs filterSet
	var kept []entry
	for i := len(set) - 1; i >= 0; i-- {
		e := set[i]
		if _, ok := e.Key.(symbol); !ok {
			continue
		}
		d, isDescribed := e.Value.(described)
		name := descriptorName(d.Desc)
		switch {
		case string(e.Key.(symbol)) == "sql-filter":
			// SQL and property filter expressions are mutually exclusive.
			if len(fs.props) > 0 || fs.sql != nil || !isDescribed {
				continue
			}
			if name != "amqp:sql-filter" && descriptorCode(d.Desc) != descSQLFilter {
				continue
			}
			src, isStr := d.Value.(string)
			if !isStr {
				continue
			}
			n, err := parseSQL(src)
			if err != nil {
				continue
			}
			fs.sql = n
			kept = append(kept, e)
		case isDescribed && strings.HasPrefix(name, "rabbitmq:stream-"):
			if validStreamFilter(name, d.Value) {
				kept = append(kept, e)
			}
		case !isDescribed && strings.HasPrefix(string(e.Key.(symbol)), "rabbitmq:stream-"):
			// RabbitMQ's amqp_filter_set_bug: the key names the filter.
			if validStreamFilter(string(e.Key.(symbol)), e.Value) {
				kept = append(kept, e)
			}
		case isDescribed:
			f, ok := parsePropFilter(d)
			if !ok || fs.sql != nil || len(fs.props) > 0 && hasSection(fs.props, f.app) {
				continue
			}
			fs.props = append(fs.props, f)
			kept = append(kept, e)
		}
	}
	for i := len(kept) - 1; i >= 0; i-- {
		fs.effective = append(fs.effective, kept[i])
	}
	return fs
}

func descriptorName(d any) string {
	switch x := d.(type) {
	case symbol:
		return string(x)
	case string:
		return x
	}
	return ""
}

func hasSection(fs []propFilter, app bool) bool {
	for _, f := range fs {
		if f.app == app {
			return true
		}
	}
	return false
}

// validStreamFilter reports whether RabbitMQ keeps a rabbitmq:stream-*
// filter.
func validStreamFilter(name string, v any) bool {
	switch name {
	case "rabbitmq:stream-offset-spec":
		switch x := v.(type) {
		case timestamp, string, symbol:
			return true
		default:
			n, ok := integer(x)
			return ok && n >= 0
		}
	case "rabbitmq:stream-filter":
		switch v.(type) {
		case []any, string:
			return true
		}
	case "rabbitmq:stream-match-unfiltered":
		_, ok := v.(bool)
		return ok
	}
	return false
}

func integer(v any) (int64, bool) {
	switch x := v.(type) {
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
		if x > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	}
	return 0, false
}

// parsePropFilter parses a properties or application-properties filter.
func parsePropFilter(d described) (propFilter, bool) {
	var app bool
	switch {
	case descriptorName(d.Desc) == "amqp:properties-filter" || descriptorCode(d.Desc) == descPropertiesFilter:
	case descriptorName(d.Desc) == "amqp:application-properties-filter" || descriptorCode(d.Desc) == descAppPropertiesFilter:
		app = true
	default:
		return propFilter{}, false
	}
	m, ok := d.Value.(orderedMap)
	if !ok || len(m) == 0 || len(m) > maxFilterFields {
		return propFilter{}, false
	}
	f := propFilter{app: app}
	for _, e := range m {
		var pm propMatch
		var ok bool
		if app {
			pm, ok = parseAppField(e)
		} else {
			pm, ok = parsePropField(e)
		}
		if !ok {
			return propFilter{}, false
		}
		f.fields = append(f.fields, pm)
	}
	return f, true
}

func parsePropField(e entry) (propMatch, bool) {
	k, ok := e.Key.(symbol)
	if !ok {
		return propMatch{}, false
	}
	idx, ok := propertyFields[string(k)]
	if !ok {
		return propMatch{}, false
	}
	pm := propMatch{index: idx}
	switch string(k) {
	case "message-id", "correlation-id":
		switch x := e.Value.(type) {
		case uint64, uuid, []byte:
			pm.ref = refValue{v: normalize(x)}
		case string:
			pm.ref, ok = stringRef(x)
		default:
			return propMatch{}, false
		}
	case "user-id":
		b, isBin := e.Value.([]byte)
		if !isBin {
			return propMatch{}, false
		}
		pm.ref = refValue{v: string(b)}
	case "to", "subject", "reply-to", "group-id", "reply-to-group-id":
		s, isStr := e.Value.(string)
		if !isStr {
			return propMatch{}, false
		}
		pm.ref, ok = stringRef(s)
	case "content-type", "content-encoding":
		s, isSym := e.Value.(symbol)
		if !isSym {
			return propMatch{}, false
		}
		pm.ref = refValue{v: string(s)}
	case "absolute-expiry-time", "creation-time":
		t, isTS := e.Value.(timestamp)
		if !isTS {
			return propMatch{}, false
		}
		pm.ref = refValue{v: normalize(t)}
	case "group-sequence":
		n, isUint := e.Value.(uint32)
		if !isUint {
			return propMatch{}, false
		}
		pm.ref = refValue{v: normalize(n)}
	}
	return pm, ok
}

func parseAppField(e entry) (propMatch, bool) {
	k, ok := e.Key.(string)
	if !ok {
		return propMatch{}, false
	}
	pm := propMatch{key: k}
	if s, isStr := e.Value.(string); isStr {
		pm.ref, ok = stringRef(s)
		return pm, ok
	}
	if e.Value == nil {
		pm.ref = refValue{kind: refNull}
	} else {
		pm.ref = refValue{v: normalize(e.Value)}
	}
	return pm, true
}

// stringRef reads the string modifiers of a reference value: &p: prefix, &s:
// suffix, && an escaped &; any other & is invalid.
func stringRef(s string) (refValue, bool) {
	switch {
	case strings.HasPrefix(s, "&s:"):
		return refValue{kind: refSuffix, s: s[3:]}, true
	case strings.HasPrefix(s, "&p:"):
		return refValue{kind: refPrefix, s: s[3:]}, true
	case strings.HasPrefix(s, "&&"):
		return refValue{v: s[1:]}, true
	case strings.HasPrefix(s, "&"):
		return refValue{}, false
	}
	return refValue{v: s}, true
}

// normalize makes values comparable as Erlang compares them with ==:
// strings, symbols and binaries are their bytes, and numbers are equal
// across types.
func normalize(v any) any {
	switch x := v.(type) {
	case string:
		return x
	case symbol:
		return string(x)
	case str:
		return string(x)
	case []byte:
		return string(x)
	case uuid:
		return string(x[:])
	case timestamp:
		return float64(x)
	case float32:
		return float64(x)
	case float64:
		return x
	case char:
		return float64(x)
	case bool, nil:
		return x
	}
	if n, ok := integer(v); ok {
		return float64(n)
	}
	if u, ok := v.(uint64); ok {
		return float64(u)
	}
	return v
}

func (r refValue) match(v any) bool {
	switch r.kind {
	case refNull:
		return true
	case refPrefix, refSuffix:
		s, ok := normalize(v).(string)
		if !ok {
			return false
		}
		if r.kind == refPrefix {
			return strings.HasPrefix(s, r.s)
		}
		return strings.HasSuffix(s, r.s)
	}
	nv := normalize(v)
	if a, ok := nv.(float64); ok {
		b, ok := r.v.(float64)
		return ok && a == b
	}
	if a, ok := nv.([]byte); ok {
		b, ok := r.v.([]byte)
		return ok && bytes.Equal(a, b)
	}
	return nv == r.v
}

// match evaluates the set's filter expressions on a message, read as an
// AMQP 1.0 consumer would receive it.
func (fs filterSet) match(msg *model.Message) bool {
	sections, err := splitSections(encodeDelivery(model.Entry{Message: msg}))
	if err != nil {
		return false
	}
	var header, props []any
	var app map[string]any
	for _, s := range sections {
		switch s.code {
		case secHeader:
			header = asList(s.value)
		case secProperties:
			props = asList(s.value)
		case secAppProps:
			app = asMap(s.value)
		}
	}
	if fs.sql != nil {
		return fs.sql.eval(&sqlMessage{priority: field(header, 1), props: props, app: app}) == true
	}
	for _, f := range fs.props {
		for _, pm := range f.fields {
			if f.app {
				v, ok := app[pm.key]
				if !ok || !pm.ref.match(v) {
					return false
				}
				continue
			}
			if !pm.ref.match(field(props, pm.index)) {
				return false
			}
		}
	}
	return true
}

// orderedFilterSet decodes an attach's source filter set again, in order and
// with its keys' types, and parses it.
func orderedFilterSet(f *frame) (filterSet, bool) {
	d := &decoder{b: f.Perf, ordered: true}
	perf, ok := d.value().(described)
	if !ok || d.err != nil {
		return filterSet{}, false
	}
	set, ok := describedField(field(asList(perf.Value), 5), 7).(orderedMap)
	if !ok {
		return filterSet{}, false
	}
	return parseFilterSet(set), true
}

// replyTerminus is the source an attach is answered with, as RabbitMQ sets
// it: the filters in place, the distribution mode (copy for a stream, move
// by default otherwise), the supported outcomes and no capabilities.
func replyTerminus(source any, stream bool, effective orderedMap, hasFilter bool) any {
	d, ok := source.(described)
	if !ok {
		return source
	}
	fields := append([]any(nil), asList(d.Value)...)
	for len(fields) < 11 {
		fields = append(fields, nil)
	}
	switch {
	case stream:
		fields[6] = symbol("copy")
	case fields[6] == nil:
		fields[6] = symbol("move")
	}
	fields[7] = nil
	if hasFilter {
		fields[7] = effective
	}
	fields[8] = described{Desc: uint64(descReleased), Value: []any{}}
	if fields[9] == nil {
		fields[9] = outcomeSymbols()
	}
	fields[10] = nil
	return described{Desc: d.Desc, Value: fields}
}

// offeredCapabilities are the link capabilities RabbitMQ offers for a
// queue: streams support the filter expressions.
func offeredCapabilities(q *broker.Queue) any {
	if !q.IsStream() {
		return nil
	}
	return array{Code: 0xa3, Items: []any{symbol("AMQP_FILTEX_PROP_V1_0"), symbol("AMQP_FILTEX_SQL_V1_0")}}
}
