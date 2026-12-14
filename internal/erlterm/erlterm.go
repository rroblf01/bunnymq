// Package erlterm parses Erlang terms as written in RabbitMQ configuration
// (advanced.config, LDAP queries): atoms, integers, floats, strings,
// binaries, tuples, lists and maps.
package erlterm

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Term is an Erlang term: Atom, Int, Float, String (a character list
// written in double quotes), Binary, Tuple, List or Map.
type Term any

type (
	Atom   string
	Int    int64
	Float  float64
	String string
	Binary string
	Tuple  []Term
	List   []Term
	// Map keeps the order of its entries.
	Map [][2]Term
)

// Parse parses one term; a trailing '.' is optional.
func Parse(s string) (Term, error) {
	p := &parser{src: s}
	t, err := p.term()
	if err != nil {
		return nil, err
	}
	p.skip()
	if p.pos < len(p.src) && p.src[p.pos] == '.' {
		p.pos++
	}
	p.skip()
	if p.pos != len(p.src) {
		return nil, p.errorf("unexpected %q", p.rest())
	}
	return t, nil
}

type parser struct {
	src string
	pos int
}

func (p *parser) rest() string {
	r := p.src[p.pos:]
	if len(r) > 20 {
		r = r[:20]
	}
	return r
}

func (p *parser) errorf(format string, args ...any) error {
	line := 1 + strings.Count(p.src[:p.pos], "\n")
	return fmt.Errorf("line %d: %s", line, fmt.Sprintf(format, args...))
}

func (p *parser) skip() {
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		switch {
		case c == '%':
			for p.pos < len(p.src) && p.src[p.pos] != '\n' {
				p.pos++
			}
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *parser) peek() byte {
	p.skip()
	if p.pos >= len(p.src) {
		return 0
	}
	return p.src[p.pos]
}

func (p *parser) expect(c byte) error {
	if p.peek() != c {
		return p.errorf("expected %q at %q", c, p.rest())
	}
	p.pos++
	return nil
}

func (p *parser) term() (Term, error) {
	c := p.peek()
	switch {
	case c == 0:
		return nil, p.errorf("unexpected end of input")
	case c == '{':
		p.pos++
		items, err := p.seq('}')
		return Tuple(items), err
	case c == '[':
		p.pos++
		items, err := p.seq(']')
		return List(items), err
	case c == '#':
		p.pos++
		if err := p.expect('{'); err != nil {
			return nil, err
		}
		var m Map
		if p.peek() == '}' {
			p.pos++
			return m, nil
		}
		for {
			k, err := p.term()
			if err != nil {
				return nil, err
			}
			p.skip()
			if !strings.HasPrefix(p.src[p.pos:], "=>") {
				return nil, p.errorf("expected => at %q", p.rest())
			}
			p.pos += 2
			v, err := p.term()
			if err != nil {
				return nil, err
			}
			m = append(m, [2]Term{k, v})
			switch p.peek() {
			case ',':
				p.pos++
			case '}':
				p.pos++
				return m, nil
			default:
				return nil, p.errorf("expected , or } at %q", p.rest())
			}
		}
	case c == '<':
		if !strings.HasPrefix(p.src[p.pos:], "<<") {
			return nil, p.errorf("unexpected %q", p.rest())
		}
		p.pos += 2
		var b strings.Builder
		for {
			switch p.peek() {
			case '>':
				if !strings.HasPrefix(p.src[p.pos:], ">>") {
					return nil, p.errorf("expected >> at %q", p.rest())
				}
				p.pos += 2
				return Binary(b.String()), nil
			case '"':
				s, err := p.quoted('"')
				if err != nil {
					return nil, err
				}
				b.WriteString(s)
			default:
				t, err := p.term()
				if err != nil {
					return nil, err
				}
				n, ok := t.(Int)
				if !ok || n < 0 || n > 255 {
					return nil, p.errorf("bad binary element")
				}
				b.WriteByte(byte(n))
			}
			if p.peek() == ',' {
				p.pos++
			}
		}
	case c == '"':
		s, err := p.quoted('"')
		if err != nil {
			return nil, err
		}
		// Adjacent strings are concatenated.
		for p.peek() == '"' {
			more, err := p.quoted('"')
			if err != nil {
				return nil, err
			}
			s += more
		}
		return String(s), nil
	case c == '\'':
		s, err := p.quoted('\'')
		return Atom(s), err
	case c == '$':
		p.pos++
		r, size := utf8.DecodeRuneInString(p.src[p.pos:])
		if r == '\\' {
			s, err := p.escape()
			if err != nil {
				return nil, err
			}
			r, _ = utf8.DecodeRuneInString(s)
			return Int(r), nil
		}
		p.pos += size
		return Int(r), nil
	case c == '-' || c >= '0' && c <= '9':
		return p.number()
	case c >= 'a' && c <= 'z':
		start := p.pos
		for p.pos < len(p.src) {
			r, size := utf8.DecodeRuneInString(p.src[p.pos:])
			if !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '@') {
				break
			}
			p.pos += size
		}
		return Atom(p.src[start:p.pos]), nil
	}
	return nil, p.errorf("unexpected %q", p.rest())
}

func (p *parser) seq(end byte) ([]Term, error) {
	items := []Term{}
	if p.peek() == end {
		p.pos++
		return items, nil
	}
	for {
		t, err := p.term()
		if err != nil {
			return nil, err
		}
		items = append(items, t)
		switch p.peek() {
		case ',':
			p.pos++
		case end:
			p.pos++
			return items, nil
		default:
			return nil, p.errorf("expected , or %q at %q", end, p.rest())
		}
	}
}

func (p *parser) number() (Term, error) {
	start := p.pos
	if p.src[p.pos] == '-' {
		p.pos++
	}
	for p.pos < len(p.src) && (p.src[p.pos] >= '0' && p.src[p.pos] <= '9' || p.src[p.pos] == '_') {
		p.pos++
	}
	if p.pos < len(p.src) && p.src[p.pos] == '#' {
		base, err := strconv.Atoi(strings.ReplaceAll(p.src[start:p.pos], "_", ""))
		if err != nil {
			return nil, p.errorf("bad number")
		}
		p.pos++
		ds := p.pos
		for p.pos < len(p.src) && strings.ContainsRune("0123456789abcdefABCDEF_", rune(p.src[p.pos])) {
			p.pos++
		}
		n, err := strconv.ParseInt(strings.ReplaceAll(p.src[ds:p.pos], "_", ""), base, 64)
		if err != nil {
			return nil, p.errorf("bad number")
		}
		return Int(n), nil
	}
	isFloat := false
	if p.pos+1 < len(p.src) && p.src[p.pos] == '.' && p.src[p.pos+1] >= '0' && p.src[p.pos+1] <= '9' {
		isFloat = true
		p.pos++
		for p.pos < len(p.src) && (p.src[p.pos] >= '0' && p.src[p.pos] <= '9' || strings.ContainsRune("eE+-", rune(p.src[p.pos]))) {
			p.pos++
		}
	}
	text := strings.ReplaceAll(p.src[start:p.pos], "_", "")
	if isFloat {
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return nil, p.errorf("bad number %q", text)
		}
		return Float(f), nil
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return nil, p.errorf("bad number %q", text)
	}
	return Int(n), nil
}

func (p *parser) quoted(q byte) (string, error) {
	if err := p.expect(q); err != nil {
		return "", err
	}
	var b strings.Builder
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		switch c {
		case q:
			p.pos++
			return b.String(), nil
		case '\\':
			s, err := p.escape()
			if err != nil {
				return "", err
			}
			b.WriteString(s)
		default:
			b.WriteByte(c)
			p.pos++
		}
	}
	return "", p.errorf("unterminated string")
}

// escape reads an escape sequence starting at a backslash.
func (p *parser) escape() (string, error) {
	p.pos++
	if p.pos >= len(p.src) {
		return "", p.errorf("unterminated escape")
	}
	c := p.src[p.pos]
	p.pos++
	switch c {
	case 'n':
		return "\n", nil
	case 't':
		return "\t", nil
	case 'r':
		return "\r", nil
	case 's':
		return " ", nil
	case 'e':
		return "\x1b", nil
	case 'b':
		return "\b", nil
	case 'f':
		return "\f", nil
	case 'v':
		return "\v", nil
	case 'd':
		return "\x7f", nil
	case 'x':
		var digits string
		if p.pos < len(p.src) && p.src[p.pos] == '{' {
			end := strings.IndexByte(p.src[p.pos:], '}')
			if end < 0 {
				return "", p.errorf("bad escape")
			}
			digits = p.src[p.pos+1 : p.pos+end]
			p.pos += end + 1
		} else if p.pos+2 <= len(p.src) {
			digits = p.src[p.pos : p.pos+2]
			p.pos += 2
		}
		n, err := strconv.ParseUint(digits, 16, 32)
		if err != nil {
			return "", p.errorf("bad escape")
		}
		return string(rune(n)), nil
	}
	if c >= '0' && c <= '7' {
		start := p.pos - 1
		for p.pos < len(p.src) && p.pos-start < 3 && p.src[p.pos] >= '0' && p.src[p.pos] <= '7' {
			p.pos++
		}
		n, _ := strconv.ParseUint(p.src[start:p.pos], 8, 32)
		return string(rune(n)), nil
	}
	return string(c), nil
}

// Text returns the text of a string, binary or atom, and whether t is one.
// A list of integers (a character list) also counts as a string.
func Text(t Term) (string, bool) {
	switch v := t.(type) {
	case String:
		return string(v), true
	case Binary:
		return string(v), true
	case Atom:
		return string(v), true
	case List:
		var b strings.Builder
		for _, e := range v {
			n, ok := e.(Int)
			if !ok {
				return "", false
			}
			b.WriteRune(rune(n))
		}
		return b.String(), true
	}
	return "", false
}

// Equal compares terms as Erlang's =:= does; a String equals the list of
// its characters.
func Equal(a, b Term) bool {
	norm := func(t Term) Term {
		if s, ok := t.(String); ok {
			l := List{}
			for _, r := range string(s) {
				l = append(l, Int(r))
			}
			return l
		}
		return t
	}
	a, b = norm(a), norm(b)
	switch x := a.(type) {
	case List:
		y, ok := b.(List)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !Equal(x[i], y[i]) {
				return false
			}
		}
		return true
	case Tuple:
		y, ok := b.(Tuple)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !Equal(x[i], y[i]) {
				return false
			}
		}
		return true
	case Map:
		y, ok := b.(Map)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !Equal(x[i][0], y[i][0]) || !Equal(x[i][1], y[i][1]) {
				return false
			}
		}
		return true
	}
	return a == b
}
