package amqp10

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// symbol is an AMQP 1.0 symbol.
type symbol string

// str is an AMQP 1.0 utf8 string; plain Go strings encode the same way.
type str string

// described is an AMQP 1.0 described type.
type described struct {
	Desc  any
	Value any
}

// uuid is an AMQP 1.0 uuid.
type uuid [16]byte

// timestamp is an AMQP 1.0 timestamp in milliseconds since the epoch.
type timestamp int64

// char is an AMQP 1.0 char.
type char rune

// entry is a key and value of an ordered map.
type entry struct {
	Key   any // symbol, string or another AMQP value
	Value any
}

// orderedMap is an AMQP 1.0 map whose keys keep their type and order.
type orderedMap []entry

// array is an AMQP 1.0 array: Code is the element constructor (0xa1 utf8,
// 0xa3 symbol, 0xd1 map, 0x81 long...).
type array struct {
	Code  byte
	Items []any
}

// raw is an already encoded AMQP 1.0 value, written as it is.
type raw []byte

type decimal struct {
	Scale byte
	Value []byte
}

type decoder struct {
	b   []byte
	pos int
	err error
	// ordered decodes maps as orderedMap, keeping their keys' types and
	// order.
	ordered bool
}

func newDecoder(b []byte) *decoder { return &decoder{b: b} }

func (d *decoder) fail(err error) {
	if d.err == nil {
		d.err = err
	}
}

func (d *decoder) take(n int) []byte {
	if d.err != nil || n < 0 || d.pos+n > len(d.b) {
		d.fail(errors.New("amqp10: short buffer"))
		return nil
	}
	b := d.b[d.pos : d.pos+n]
	d.pos += n
	return b
}

func (d *decoder) u8() uint8 {
	b := d.take(1)
	if b == nil {
		return 0
	}
	return b[0]
}
func (d *decoder) u16() uint16 {
	b := d.take(2)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint16(b)
}
func (d *decoder) u32() uint32 {
	b := d.take(4)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint32(b)
}
func (d *decoder) u64() uint64 {
	b := d.take(8)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (d *decoder) value() any {
	code := d.u8()
	if d.err != nil {
		return nil
	}
	if code == 0x00 { // described
		desc := d.value()
		val := d.value()
		return described{Desc: desc, Value: val}
	}
	return d.typed(code)
}

// typed decodes a value whose constructor is code: it also decodes array
// elements, which share their array's constructor.
func (d *decoder) typed(code byte) any {
	switch code {
	case 0x40:
		return nil
	case 0x41:
		return true
	case 0x42:
		return false
	case 0x43:
		return uint32(0)
	case 0x44:
		return uint64(0)
	case 0x45:
		return []any{}
	case 0x50:
		return d.u8()
	case 0x51:
		return int8(d.u8())
	case 0x52:
		return uint32(d.u8())
	case 0x53:
		return uint64(d.u8())
	case 0x54:
		return int32(int8(d.u8()))
	case 0x55:
		return int64(int8(d.u8()))
	case 0x56:
		return d.u8() != 0
	case 0x60:
		return d.u16()
	case 0x61:
		return int16(d.u16())
	case 0x70:
		return d.u32()
	case 0x71:
		return int32(d.u32())
	case 0x72:
		return math.Float32frombits(d.u32())
	case 0x73:
		return char(d.u32())
	case 0x74:
		return decimal{Scale: d.u8(), Value: d.take(4)}
	case 0x80:
		return d.u64()
	case 0x81:
		return int64(d.u64())
	case 0x82:
		return math.Float64frombits(d.u64())
	case 0x83:
		return timestamp(int64(d.u64()))
	case 0x84:
		return decimal{Scale: d.u8(), Value: d.take(8)}
	case 0x94:
		return decimal{Scale: d.u8(), Value: d.take(16)}
	case 0x98:
		var u uuid
		copy(u[:], d.take(16))
		return u
	case 0xa0:
		return append([]byte(nil), d.take(int(d.u8()))...)
	case 0xa1:
		return string(d.take(int(d.u8())))
	case 0xa3:
		return symbol(d.take(int(d.u8())))
	case 0xb0:
		return append([]byte(nil), d.take(int(d.u32()))...)
	case 0xb1:
		return string(d.take(int(d.u32())))
	case 0xb3:
		return symbol(d.take(int(d.u32())))
	case 0xc0, 0xd0:
		var count int
		if code == 0xc0 {
			d.u8()
			count = int(d.u8())
		} else {
			d.u32()
			count = int(d.u32())
		}
		if count > len(d.b)-d.pos {
			d.fail(errors.New("amqp10: bad list count"))
			return nil
		}
		out := make([]any, 0, count)
		for i := 0; i < count && d.err == nil; i++ {
			out = append(out, d.value())
		}
		return out
	case 0xc1, 0xd1:
		var count int
		if code == 0xc1 {
			d.u8()
			count = int(d.u8())
		} else {
			d.u32()
			count = int(d.u32())
		}
		if count > len(d.b)-d.pos {
			d.fail(errors.New("amqp10: bad map count"))
			return nil
		}
		// count is the number of keys and values.
		if d.ordered {
			om := make(orderedMap, 0, count/2)
			for i := 0; i+1 < count && d.err == nil; i += 2 {
				k := d.value()
				om = append(om, entry{Key: k, Value: d.value()})
			}
			return om
		}
		out := make(map[string]any, count/2)
		for i := 0; i+1 < count && d.err == nil; i += 2 {
			k := d.value()
			v := d.value()
			out[keyString(k)] = v
		}
		return out
	case 0xe0, 0xf0:
		var count int
		if code == 0xe0 {
			d.u8()
			count = int(d.u8())
		} else {
			d.u32()
			count = int(d.u32())
		}
		elem := d.u8()
		if elem == 0x00 { // described elements: descriptor then constructor
			desc := d.value()
			elem = d.u8()
			out := make([]any, 0)
			for i := 0; i < count && d.err == nil; i++ {
				out = append(out, described{Desc: desc, Value: d.typed(elem)})
			}
			return out
		}
		if count > len(d.b)-d.pos+1 {
			d.fail(errors.New("amqp10: bad array count"))
			return nil
		}
		out := make([]any, 0, count)
		for i := 0; i < count && d.err == nil; i++ {
			out = append(out, d.typed(elem))
		}
		return array{Code: elem, Items: out}
	default:
		d.fail(fmt.Errorf("amqp10: unknown type code 0x%02x", code))
		return nil
	}
}

// keyString returns the string form of a map key.
func keyString(k any) string {
	switch x := k.(type) {
	case string:
		return x
	case symbol:
		return string(x)
	}
	return fmt.Sprint(k)
}

// rawEntry is a map entry with its value still encoded.
type rawEntry struct {
	Key   string
	Raw   []byte // the encoded key and value
	Value any
}

// rawMap splits an encoded map into its entries, keeping their encoding.
func rawMap(b []byte) ([]rawEntry, error) {
	d := newDecoder(b)
	code := d.u8()
	var count int
	switch code {
	case 0xc1:
		d.u8()
		count = int(d.u8())
	case 0xd1:
		d.u32()
		count = int(d.u32())
	case 0x40:
		return nil, nil
	default:
		return nil, errors.New("amqp10: not a map")
	}
	var out []rawEntry
	for i := 0; i+1 < count && d.err == nil; i += 2 {
		start := d.pos
		k := d.value()
		v := d.value()
		if d.err != nil {
			break
		}
		out = append(out, rawEntry{Key: keyString(k), Raw: b[start:d.pos], Value: v})
	}
	return out, d.err
}

type encoder struct {
	b []byte
}

func (e *encoder) raw(b ...byte) { e.b = append(e.b, b...) }

func (e *encoder) value(v any) {
	switch x := v.(type) {
	case nil:
		e.raw(0x40)
	case bool:
		if x {
			e.raw(0x41)
		} else {
			e.raw(0x42)
		}
	case uint8:
		e.raw(0x50, x)
	case int8:
		e.raw(0x51, byte(x))
	case uint16:
		e.raw(0x60)
		e.b = binary.BigEndian.AppendUint16(e.b, x)
	case int16:
		e.raw(0x61)
		e.b = binary.BigEndian.AppendUint16(e.b, uint16(x))
	case uint32:
		e.raw(0x70)
		e.b = binary.BigEndian.AppendUint32(e.b, x)
	case int32:
		e.raw(0x71)
		e.b = binary.BigEndian.AppendUint32(e.b, uint32(x))
	case int:
		e.value(int64(x))
	case uint:
		e.value(uint64(x))
	case uint64:
		e.raw(0x80)
		e.b = binary.BigEndian.AppendUint64(e.b, x)
	case int64:
		e.raw(0x81)
		e.b = binary.BigEndian.AppendUint64(e.b, uint64(x))
	case float32:
		e.raw(0x72)
		e.b = binary.BigEndian.AppendUint32(e.b, math.Float32bits(x))
	case float64:
		e.raw(0x82)
		e.b = binary.BigEndian.AppendUint64(e.b, math.Float64bits(x))
	case string:
		e.str(x)
	case str:
		e.str(string(x))
	case symbol:
		e.symbol(string(x))
	case []byte:
		e.binary(x)
	case time.Time:
		e.raw(0x83)
		e.b = binary.BigEndian.AppendUint64(e.b, uint64(x.UnixMilli()))
	case timestamp:
		e.raw(0x83)
		e.b = binary.BigEndian.AppendUint64(e.b, uint64(x))
	case uuid:
		e.raw(0x98)
		e.b = append(e.b, x[:]...)
	case char:
		e.raw(0x73)
		e.b = binary.BigEndian.AppendUint32(e.b, uint32(x))
	case orderedMap:
		e.orderedMap(x)
	case array:
		e.array(x)
	case raw:
		e.b = append(e.b, x...)
	case described:
		e.raw(0x00)
		e.descriptor(x.Desc)
		e.value(x.Value)
	case []any:
		e.list(x)
	case map[string]any:
		e.mapValue(x)
	case model.Table:
		e.mapValue(map[string]any(x))
	case map[any]any:
		m := make(map[string]any, len(x))
		for k, v := range x {
			m[fmt.Sprint(k)] = v
		}
		e.mapValue(m)
	case []string:
		e.symbolArray(x)
	default:
		panic(fmt.Sprintf("amqp10: cannot encode %T", v))
	}
}

func (e *encoder) descriptor(v any) {
	switch x := v.(type) {
	case uint64:
		e.value(x)
	case uint32:
		e.value(x)
	case int:
		e.value(uint64(x))
	case string:
		e.symbol(x)
	case symbol:
		e.symbol(string(x))
	default:
		e.value(fmt.Sprint(v))
	}
}

func (e *encoder) str(s string) {
	if len(s) <= 255 {
		e.raw(0xa1, byte(len(s)))
		e.b = append(e.b, s...)
		return
	}
	e.raw(0xb1)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(len(s)))
	e.b = append(e.b, s...)
}

func (e *encoder) symbol(s string) {
	if len(s) <= 255 {
		e.raw(0xa3, byte(len(s)))
		e.b = append(e.b, s...)
		return
	}
	e.raw(0xb3)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(len(s)))
	e.b = append(e.b, s...)
}

func (e *encoder) binary(b []byte) {
	if len(b) <= 255 {
		e.raw(0xa0, byte(len(b)))
		e.b = append(e.b, b...)
		return
	}
	e.raw(0xb0)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(len(b)))
	e.b = append(e.b, b...)
}

func (e *encoder) list(v []any) {
	start := len(e.b)
	e.raw(0xd0)
	e.b = append(e.b, 0, 0, 0, 0)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(len(v)))
	for _, item := range v {
		e.value(item)
	}
	size := uint32(len(e.b) - start - 5) // bytes after the size field
	binary.BigEndian.PutUint32(e.b[start+1:start+5], size)
}

func (e *encoder) mapValue(m map[string]any) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	start := len(e.b)
	e.raw(0xd1)
	e.b = append(e.b, 0, 0, 0, 0)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(2*len(m))) // keys and values
	for _, k := range keys {
		e.value(str(k))
		e.value(m[k])
	}
	size := uint32(len(e.b) - start - 5) // bytes after the size field
	binary.BigEndian.PutUint32(e.b[start+1:start+5], size)
}

func (e *encoder) orderedMap(m orderedMap) {
	start := len(e.b)
	e.raw(0xd1)
	e.b = append(e.b, 0, 0, 0, 0)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(2*len(m)))
	for _, kv := range m {
		e.value(kv.Key)
		e.value(kv.Value)
	}
	size := uint32(len(e.b) - start - 5) // bytes after the size field
	binary.BigEndian.PutUint32(e.b[start+1:start+5], size)
}

// array encodes an array: the element constructor once, then every element
// without its own constructor.
func (e *encoder) array(a array) {
	start := len(e.b)
	e.raw(0xf0)
	e.b = append(e.b, 0, 0, 0, 0)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(len(a.Items)))
	code := a.Code
	switch code {
	case 0xa1:
		code = 0xb1
	case 0xa3:
		code = 0xb3
	case 0xa0:
		code = 0xb0
	case 0xc1:
		code = 0xd1
	case 0xc0:
		code = 0xd0
	}
	e.raw(code)
	for _, item := range a.Items {
		sub := &encoder{}
		switch v := item.(type) {
		case orderedMap:
			sub.orderedMap(v)
		case map[string]any:
			sub.mapValue(v)
		case []any:
			sub.list(v)
		default:
			sub.value(v)
			if code == 0xb1 || code == 0xb3 || code == 0xb0 {
				// Elements of a string array use the 32-bit form.
				s := sub.b
				if s[0] == 0xa1 || s[0] == 0xa3 || s[0] == 0xa0 {
					n := int(s[1])
					sub.b = binary.BigEndian.AppendUint32([]byte{code}, uint32(n))
					sub.b = append(sub.b, s[2:2+n]...)
				}
			}
		}
		e.b = append(e.b, sub.b[1:]...) // without the element constructor
	}
	size := uint32(len(e.b) - start - 5)
	binary.BigEndian.PutUint32(e.b[start+1:start+5], size)
}

func (e *encoder) symbolArray(items []string) {
	start := len(e.b)
	e.raw(0xf0)
	e.b = append(e.b, 0, 0, 0, 0)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(len(items)))
	e.raw(0xb3)
	for _, s := range items {
		e.b = binary.BigEndian.AppendUint32(e.b, uint32(len(s)))
		e.b = append(e.b, s...)
	}
	size := uint32(len(e.b) - start - 5) // bytes after the size field
	binary.BigEndian.PutUint32(e.b[start+1:start+5], size)
}

// helpers

func asString(v any) string {
	switch s := v.(type) {
	case string:
		return s
	case symbol:
		return string(s)
	case str:
		return string(s)
	}
	return ""
}

func asBool(v any) bool {
	b, _ := v.(bool)
	return b
}

func asUint(v any) uint32 {
	switch x := v.(type) {
	case uint32:
		return x
	case uint8:
		return uint32(x)
	case uint16:
		return uint32(x)
	case uint64:
		return uint32(x)
	case int32:
		return uint32(x)
	case int64:
		return uint32(x)
	case int:
		return uint32(x)
	}
	return 0
}

func asUlong(v any) uint64 {
	switch x := v.(type) {
	case uint64:
		return x
	case uint32:
		return uint64(x)
	case uint16:
		return uint64(x)
	case uint8:
		return uint64(x)
	case int64:
		return uint64(x)
	case int32:
		return uint64(x)
	case int:
		return uint64(x)
	}
	return 0
}

func asList(v any) []any {
	l, _ := v.([]any)
	return l
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func field(l []any, i int) any {
	if i < 0 || i >= len(l) {
		return nil
	}
	return l[i]
}

func describedField(v any, index int) any {
	d, ok := v.(described)
	if !ok {
		return nil
	}
	return field(asList(d.Value), index)
}
