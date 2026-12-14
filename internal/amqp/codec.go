package amqp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Reader decodes AMQP primitive types from a byte slice. The first error is
// sticky and every subsequent read returns a zero value.
type Reader struct {
	buf []byte
	pos int
	err error
}

func NewReader(buf []byte) *Reader { return &Reader{buf: buf} }

func (r *Reader) Err() error { return r.err }

func (r *Reader) Remaining() int {
	if r.err != nil {
		return 0
	}
	return len(r.buf) - r.pos
}

func (r *Reader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *Reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || r.pos+n > len(r.buf) {
		r.fail(errors.New("amqp: short frame payload"))
		return nil
	}
	b := r.buf[r.pos : r.pos+n]
	r.pos += n
	return b
}

func (r *Reader) U8() uint8 {
	b := r.take(1)
	if b == nil {
		return 0
	}
	return b[0]
}

func (r *Reader) U16() uint16 {
	b := r.take(2)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint16(b)
}

func (r *Reader) U32() uint32 {
	b := r.take(4)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint32(b)
}

func (r *Reader) U64() uint64 {
	b := r.take(8)
	if b == nil {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (r *Reader) ShortStr() string {
	n := int(r.U8())
	b := r.take(n)
	if b == nil {
		return ""
	}
	return string(b)
}

func (r *Reader) LongStr() []byte {
	n := int(r.U32())
	if n < 0 || n > 256<<20 {
		r.fail(fmt.Errorf("amqp: invalid long string length %d", n))
		return nil
	}
	return r.take(n)
}

func (r *Reader) Table() model.Table {
	t, _ := r.TableKeys()
	return t
}

// TableKeys reads a table and also returns its keys in the order they were
// sent.
func (r *Reader) TableKeys() (model.Table, []string) {
	n := int(r.U32())
	if n < 0 || n > 64<<20 {
		r.fail(fmt.Errorf("amqp: invalid table length %d", n))
		return nil, nil
	}
	b := r.take(n)
	if b == nil {
		return nil, nil
	}
	sub := NewReader(b)
	t := make(model.Table)
	var keys []string
	for sub.Remaining() > 0 && sub.err == nil {
		key := sub.ShortStr()
		val := sub.FieldValue()
		if sub.err != nil {
			r.fail(sub.err)
			return nil, nil
		}
		if _, dup := t[key]; !dup {
			keys = append(keys, key)
		}
		t[key] = val
	}
	return t, keys
}

func (r *Reader) Array() []any {
	n := int(r.U32())
	if n < 0 || n > 64<<20 {
		r.fail(fmt.Errorf("amqp: invalid array length %d", n))
		return nil
	}
	b := r.take(n)
	if b == nil {
		return nil
	}
	sub := NewReader(b)
	var out []any
	for sub.Remaining() > 0 && sub.err == nil {
		out = append(out, sub.FieldValue())
	}
	if sub.err != nil {
		r.fail(sub.err)
		return nil
	}
	return out
}

func (r *Reader) FieldValue() any {
	typ := r.U8()
	switch typ {
	case 't':
		return r.U8() != 0
	case 'b':
		return int8(r.U8())
	case 'B':
		return r.U8()
	case 'U':
		return int16(r.U16())
	case 'u':
		return r.U16()
	case 'I':
		return int32(r.U32())
	case 'i':
		return r.U32()
	case 'l':
		// RabbitMQ's long is signed, whatever the 0-9-1 specification says.
		return int64(r.U64())
	case 'L':
		return r.U64()
	case 'f':
		return math.Float32frombits(r.U32())
	case 'd':
		return math.Float64frombits(r.U64())
	case 'D':
		return model.Decimal{Scale: r.U8(), Value: int32(r.U32())}
	case 's':
		return r.ShortStr()
	case 'S':
		return string(r.LongStr())
	case 'A':
		return r.Array()
	case 'T':
		return time.Unix(int64(r.U64()), 0).UTC()
	case 'F':
		return r.Table()
	case 'V':
		return nil
	case 'x':
		b := r.LongStr()
		if b == nil {
			return nil
		}
		return append([]byte(nil), b...)
	default:
		r.fail(fmt.Errorf("amqp: unknown field type %q", typ))
		return nil
	}
}

// Writer encodes AMQP primitive types.
type Writer struct {
	buf []byte
	err error
}

func NewWriter() *Writer { return &Writer{} }

func (w *Writer) Err() error { return w.err }

func (w *Writer) Bytes() []byte { return w.buf }

func (w *Writer) U8(v uint8) { w.buf = append(w.buf, v) }
func (w *Writer) U16(v uint16) {
	w.buf = binary.BigEndian.AppendUint16(w.buf, v)
}
func (w *Writer) U32(v uint32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, v)
}
func (w *Writer) U64(v uint64) {
	w.buf = binary.BigEndian.AppendUint64(w.buf, v)
}

func (w *Writer) ShortStr(s string) {
	if len(s) > 255 {
		if w.err == nil {
			w.err = fmt.Errorf("amqp: short string too long (%d bytes)", len(s))
		}
		s = s[:255]
	}
	w.U8(uint8(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *Writer) LongStr(b []byte) {
	w.U32(uint32(len(b)))
	w.buf = append(w.buf, b...)
}

// Table writes a field table with its keys sorted, so that the same table
// always encodes the same way (Go maps have no order).
func (w *Writer) Table(t model.Table) {
	start := len(w.buf)
	w.U32(0)
	var small [16]string
	keys := small[:0]
	for k := range t {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		w.ShortStr(k)
		w.FieldValue(t[k])
	}
	binary.BigEndian.PutUint32(w.buf[start:], uint32(len(w.buf)-start-4))
}

func (w *Writer) Array(a []any) {
	start := len(w.buf)
	w.U32(0)
	for _, v := range a {
		w.FieldValue(v)
	}
	binary.BigEndian.PutUint32(w.buf[start:], uint32(len(w.buf)-start-4))
}

func (w *Writer) FieldValue(v any) {
	switch x := v.(type) {
	case nil:
		w.U8('V')
	case bool:
		w.U8('t')
		if x {
			w.U8(1)
		} else {
			w.U8(0)
		}
	case int8:
		w.U8('b')
		w.U8(uint8(x))
	case uint8:
		w.U8('B')
		w.U8(x)
	case int16:
		w.U8('U')
		w.U16(uint16(x))
	case uint16:
		w.U8('u')
		w.U16(x)
	case int32:
		w.U8('I')
		w.U32(uint32(x))
	case uint32:
		w.U8('i')
		w.U32(x)
	case int64:
		// RabbitMQ only emits the signed long 'l': clients such as the Java
		// one reject 'L'.
		w.U8('l')
		w.U64(uint64(x))
	case uint64:
		w.U8('l')
		w.U64(x)
	case int:
		w.U8('l')
		w.U64(uint64(x))
	case uint:
		w.U8('l')
		w.U64(uint64(x))
	case float32:
		w.U8('f')
		w.U32(math.Float32bits(x))
	case float64:
		w.U8('d')
		w.U64(math.Float64bits(x))
	case model.Decimal:
		w.U8('D')
		w.U8(x.Scale)
		w.U32(uint32(x.Value))
	case string:
		w.U8('S')
		w.LongStr([]byte(x))
	case []byte:
		w.U8('x')
		w.LongStr(x)
	case time.Time:
		w.U8('T')
		w.U64(uint64(x.Unix()))
	case model.Table:
		w.U8('F')
		w.Table(x)
	case map[string]any:
		w.U8('F')
		w.Table(model.Table(x))
	case []any:
		w.U8('A')
		w.Array(x)
	case []string:
		w.U8('A')
		a := make([]any, len(x))
		for i, s := range x {
			a[i] = s
		}
		w.Array(a)
	default:
		if w.err == nil {
			w.err = fmt.Errorf("amqp: cannot encode field value of type %T", v)
		}
	}
}
