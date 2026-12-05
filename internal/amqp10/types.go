package amqp10

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// described is an AMQP 1.0 described type.
type symbol string

type str string

type described struct {
	Desc  any
	Value any
}

type decimal struct {
	Scale byte
	Value []byte
}

type decoder struct {
	b   []byte
	pos int
	err error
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
	switch code {
	case 0x00: // described
		desc := d.value()
		val := d.value()
		return described{Desc: desc, Value: val}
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
		return rune(d.u32())
	case 0x74:
		return decimal{Scale: d.u8(), Value: d.take(4)}
	case 0x80:
		return d.u64()
	case 0x81:
		return int64(d.u64())
	case 0x82:
		return math.Float64frombits(d.u64())
	case 0x83:
		return time.Unix(0, int64(d.u64())*int64(time.Millisecond)).UTC()
	case 0x84:
		return decimal{Scale: d.u8(), Value: d.take(8)}
	case 0x94:
		return decimal{Scale: d.u8(), Value: d.take(16)}
	case 0x98:
		b := d.take(16)
		if b == nil {
			return [16]byte{}
		}
		var u [16]byte
		copy(u[:], b)
		return u
	case 0xa0:
		n := int(d.u8())
		return append([]byte(nil), d.take(n)...)
	case 0xa1:
		n := int(d.u8())
		return string(d.take(n))
	case 0xa3:
		n := int(d.u8())
		return string(d.take(n))
	case 0xb0:
		n := int(d.u32())
		return append([]byte(nil), d.take(n)...)
	case 0xb1:
		n := int(d.u32())
		return string(d.take(n))
	case 0xb3:
		n := int(d.u32())
		return string(d.take(n))
	case 0xc0:
		size := int(d.u8())
		count := int(d.u8())
		start := d.pos
		out := make([]any, 0, count)
		for i := 0; i < count && d.err == nil; i++ {
			out = append(out, d.value())
		}
		if d.pos-start != size-1 {
			// Some encoders include or omit the count byte; tolerate both.
		}
		return out
	case 0xd0:
		size := int(d.u32())
		count := int(d.u32())
		start := d.pos
		out := make([]any, 0, count)
		for i := 0; i < count && d.err == nil; i++ {
			out = append(out, d.value())
		}
		if d.pos-start != size-4 {
			// tolerate encoders that differ in the size accounting
		}
		return out
	case 0xc1:
		size := int(d.u8())
		count := int(d.u8())
		start := d.pos
		out := make(map[string]any, count)
		for i := 0; i < count && d.err == nil; i++ {
			k := d.value()
			v := d.value()
			out[fmt.Sprint(k)] = v
		}
		_ = start
		_ = size
		return out
	case 0xd1:
		size := int(d.u32())
		count := int(d.u32())
		start := d.pos
		out := make(map[string]any, count)
		for i := 0; i < count && d.err == nil; i++ {
			k := d.value()
			v := d.value()
			out[fmt.Sprint(k)] = v
		}
		_ = start
		_ = size
		return out
	case 0xe0, 0xf0:
		var size, count int
		if code == 0xe0 {
			size = int(d.u8())
			count = int(d.u8())
		} else {
			size = int(d.u32())
			count = int(d.u32())
		}
		elemType := d.u8()
		start := d.pos
		out := make([]any, 0, count)
		for i := 0; i < count && d.err == nil; i++ {
			out = append(out, d.arrayElem(elemType))
		}
		_ = start
		_ = size
		return out
	default:
		d.fail(fmt.Errorf("amqp10: unknown type code 0x%02x", code))
		return nil
	}
}

func (d *decoder) arrayElem(code byte) any {
	switch code {
	case 0x50:
		return d.u8()
	case 0x51:
		return int8(d.u8())
	case 0x60:
		return d.u16()
	case 0x61:
		return int16(d.u16())
	case 0x70:
		return d.u32()
	case 0x71:
		return int32(d.u32())
	case 0x80:
		return d.u64()
	case 0x81:
		return int64(d.u64())
	case 0xa1:
		n := int(d.u8())
		return string(d.take(n))
	case 0xa3:
		n := int(d.u8())
		return string(d.take(n))
	case 0xb1:
		n := int(d.u32())
		return string(d.take(n))
	case 0xb3:
		n := int(d.u32())
		return string(d.take(n))
	default:
		d.fail(fmt.Errorf("amqp10: unsupported array element 0x%02x", code))
		return nil
	}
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
	size := uint32(len(e.b) - start - 4)
	binary.BigEndian.PutUint32(e.b[start+1:start+5], size)
}

func (e *encoder) mapValue(m map[string]any) {
	start := len(e.b)
	e.raw(0xd1)
	e.b = append(e.b, 0, 0, 0, 0)
	e.b = binary.BigEndian.AppendUint32(e.b, uint32(len(m)))
	for k, v := range m {
		e.value(str(k))
		e.value(v)
	}
	size := uint32(len(e.b) - start - 4)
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
	size := uint32(len(e.b) - start - 4)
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
