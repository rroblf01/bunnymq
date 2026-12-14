package amqp10

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// SQL filter expressions (filtex-v1.0 §6) as RabbitMQ 4.3 implements them
// (rabbit_amqp_sql_lexer, rabbit_amqp_sql_parser, rabbit_amqp_filter_sql):
// the same tokens, grammar, limits and three-valued logic. Values are nil
// (unknown), bool, int64, float64 and string (Erlang binaries: strings,
// symbols and binaries alike).

const (
	sqlMaxLength      = 4096
	sqlMaxTokens      = 200
	sqlMaxLikeSubject = 4096
	sqlDefaultPrio    = 4
)

var errSQL = errors.New("amqp10: invalid SQL filter expression")

// ---- lexer -------------------------------------------------------------------

type sqlTokKind int

const (
	tkInt sqlTokKind = iota
	tkFloat
	tkString
	tkBinary
	tkBool
	tkIdent // application property (Name) or field (Field >= 0)
	tkOp    // operators, parentheses, comma and keywords, in Text
)

type sqlToken struct {
	kind sqlTokKind
	text string // operator or keyword
	i    int64
	f    float64
	s    string
	b    bool
	fld  sqlField
}

// sqlField names a message field: a header or properties field, or an
// application property.
type sqlField struct {
	section string // "header", "properties" or "app"
	name    string
}

var sqlKeywords = map[string]bool{
	"and": true, "or": true, "not": true, "like": true, "in": true, "is": true, "null": true, "escape": true,
	"true": true, "false": true, "exists": true, "nan": true, "inf": true, "lower": true, "upper": true,
	"left": true, "right": true, "substring": true, "utc": true, "date": true,
}

var sqlWords = map[string]sqlToken{
	"AND": {kind: tkOp, text: "AND"}, "OR": {kind: tkOp, text: "OR"}, "NOT": {kind: tkOp, text: "NOT"},
	"LIKE": {kind: tkOp, text: "LIKE"}, "IN": {kind: tkOp, text: "IN"}, "IS": {kind: tkOp, text: "IS"},
	"NULL": {kind: tkOp, text: "NULL"}, "ESCAPE": {kind: tkOp, text: "ESCAPE"}, "UTC": {kind: tkOp, text: "UTC"},
	"TRUE": {kind: tkBool, b: true}, "FALSE": {kind: tkBool, b: false},
}

func isLetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }
func isDigit(c byte) bool  { return c >= '0' && c <= '9' }

// regularIDLen is the length of [a-zA-Z][a-zA-Z0-9_]* at s.
func regularIDLen(s string) int {
	if s == "" || !isLetter(s[0]) {
		return 0
	}
	n := 1
	for n < len(s) && (isLetter(s[n]) || isDigit(s[n]) || s[n] == '_') {
		n++
	}
	return n
}

// sectionIDLen is the length of [a-zA-Z][a-zA-Z_-]*\.REGULAR_ID at s.
func sectionIDLen(s string) int {
	if s == "" || !isLetter(s[0]) {
		return 0
	}
	n := 1
	for n < len(s) && (isLetter(s[n]) || s[n] == '_' || s[n] == '-') {
		n++
	}
	if n >= len(s) || s[n] != '.' {
		return 0
	}
	r := regularIDLen(s[n+1:])
	if r == 0 {
		return 0
	}
	return n + 1 + r
}

// numberLen returns the lengths of INT and FLOAT matches at s.
func numberLen(s string) (intLen, floatLen int) {
	for intLen < len(s) && isDigit(s[intLen]) {
		intLen++
	}
	if intLen == 0 || intLen+1 >= len(s) || s[intLen] != '.' || !isDigit(s[intLen+1]) {
		return intLen, 0
	}
	n := intLen + 1
	for n < len(s) && isDigit(s[n]) {
		n++
	}
	if n < len(s) && s[n] == 'E' {
		m := n + 1
		if m < len(s) && (s[m] == '+' || s[m] == '-') {
			m++
		}
		d := m
		for d < len(s) && isDigit(s[d]) {
			d++
		}
		if d > m {
			n = d
		}
	}
	return intLen, n
}

// quotedLen is the length of a '...' or "..." string (quotes doubled
// inside), or 0.
func quotedLen(s string) int {
	q := s[0]
	for i := 1; i < len(s); i++ {
		if s[i] != q {
			continue
		}
		if i+1 < len(s) && s[i+1] == q {
			i++
			continue
		}
		return i + 1
	}
	return 0
}

// binaryLen is the length of 0x({HEXDIGIT}{HEXDIGIT})+ (uppercase digits).
func binaryLen(s string) int {
	if len(s) < 4 || s[0] != '0' || s[1] != 'x' {
		return 0
	}
	isHex := func(c byte) bool { return isDigit(c) || c >= 'A' && c <= 'F' }
	n := 2
	for n+1 < len(s) && isHex(s[n]) && isHex(s[n+1]) {
		n += 2
	}
	if n == 2 {
		return 0
	}
	return n
}

// delimitedLen is the length of \[([^\[\]]|\[\[|\]\])*\], or 0.
func delimitedLen(s string) int {
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '[':
			if i+1 < len(s) && s[i+1] == '[' {
				i++
				continue
			}
			return 0
		case ']':
			if i+1 < len(s) && s[i+1] == ']' {
				i++
				continue
			}
			return i + 1
		}
	}
	return 0
}

var sqlOps = []string{"<>", "!=", ">=", "<=", "=", ">", "<", "+", "-", "*", "/", "%", "(", ")", ","}

func sectionField(id string) (sqlField, bool) {
	prefix, name, _ := strings.Cut(id, ".")
	switch prefix {
	case "header", "h":
		if name == "priority" {
			return sqlField{section: "header", name: name}, true
		}
	case "properties", "p":
		if _, ok := propertyFields[strings.ReplaceAll(name, "_", "-")]; ok {
			return sqlField{section: "properties", name: strings.ReplaceAll(name, "_", "-")}, true
		}
	case "application_properties", "a":
		return sqlField{section: "app", name: name}, true
	}
	return sqlField{}, false
}

// sqlLex tokenizes like leex: the longest match wins, and the first rule on
// a tie (keywords before identifiers).
func sqlLex(src string) ([]sqlToken, error) {
	var out []sqlToken
	for i := 0; i < len(src); {
		s := src[i:]
		switch s[0] {
		case ' ', '\t', '\f', '\n', '\r':
			i++
			continue
		}
		// Candidates, longest first.
		best, kind := 0, ""
		consider := func(n int, k string) {
			if n > best {
				best, kind = n, k
			}
		}
		for w := range sqlWords {
			if strings.HasPrefix(s, w) {
				consider(len(w), "word")
			}
		}
		for _, op := range sqlOps {
			if strings.HasPrefix(s, op) {
				consider(len(op), "op")
				break
			}
		}
		intLen, floatLen := numberLen(s)
		consider(intLen, "int")
		consider(floatLen, "float")
		if s[0] == '\'' || s[0] == '"' {
			consider(quotedLen(s), "string")
		}
		consider(binaryLen(s), "binary")
		consider(sectionIDLen(s), "section")
		if s[0] == '[' {
			consider(delimitedLen(s), "delimited")
		}
		consider(regularIDLen(s), "regular")
		if best == 0 {
			return nil, errSQL
		}
		text := s[:best]
		switch kind {
		case "word":
			out = append(out, sqlWords[text])
		case "op":
			if text == "!=" {
				text = "<>"
			}
			out = append(out, sqlToken{kind: tkOp, text: text})
		case "int":
			n, err := strconv.ParseInt(text, 10, 64)
			if err != nil {
				return nil, errSQL
			}
			out = append(out, sqlToken{kind: tkInt, i: n})
		case "float":
			f, err := strconv.ParseFloat(text, 64)
			if err != nil {
				return nil, errSQL
			}
			out = append(out, sqlToken{kind: tkFloat, f: f})
		case "string":
			q := string(text[0])
			out = append(out, sqlToken{kind: tkString, s: strings.ReplaceAll(text[1:len(text)-1], q+q, q)})
		case "binary":
			b := make([]byte, 0, (len(text)-2)/2)
			for j := 2; j < len(text); j += 2 {
				v, _ := strconv.ParseUint(text[j:j+2], 16, 8)
				b = append(b, byte(v))
			}
			out = append(out, sqlToken{kind: tkBinary, s: string(b)})
		case "section":
			f, ok := sectionField(text)
			if !ok {
				return nil, errSQL
			}
			out = append(out, sqlToken{kind: tkIdent, fld: f})
		case "delimited":
			inner := text[1 : len(text)-1]
			for j := 0; j < len(inner); j++ {
				if inner[j] < 32 || inner[j] == 127 {
					return nil, errSQL
				}
			}
			inner = strings.ReplaceAll(strings.ReplaceAll(inner, "[[", "["), "]]", "]")
			out = append(out, sqlToken{kind: tkIdent, fld: sqlField{section: "app", name: inner}})
		case "regular":
			if sqlKeywords[strings.ToLower(text)] {
				return nil, errSQL
			}
			out = append(out, sqlToken{kind: tkIdent, fld: sqlField{section: "app", name: text}})
		}
		i += best
	}
	return out, nil
}

// ---- parser ------------------------------------------------------------------

type sqlNode struct {
	op    string // literal, ident, utc, and, or, not, = <> > < >= <=, + - * / %, neg, pos, in, isnull, like
	val   any
	fld   sqlField
	kids  []*sqlNode
	like  *likePattern
	bare  bool // an identifier not in parentheses (IS NULL takes only those)
	paren bool
}

type sqlParser struct {
	toks []sqlToken
	pos  int
}

func (p *sqlParser) peekOp(text string) bool {
	return p.pos < len(p.toks) && p.toks[p.pos].kind == tkOp && p.toks[p.pos].text == text
}

func (p *sqlParser) accept(text string) bool {
	if p.peekOp(text) {
		p.pos++
		return true
	}
	return false
}

func parseSQL(src string) (*sqlNode, error) {
	if !utf8.ValidString(src) || utf8.RuneCountInString(src) > sqlMaxLength {
		return nil, errSQL
	}
	toks, err := sqlLex(src)
	if err != nil || len(toks) > sqlMaxTokens || len(toks) == 0 {
		return nil, errSQL
	}
	p := &sqlParser{toks: toks}
	n, err := p.or()
	if err != nil || p.pos != len(p.toks) {
		return nil, errSQL
	}
	return n, nil
}

func (p *sqlParser) or() (*sqlNode, error) {
	l, err := p.and()
	for err == nil && p.accept("OR") {
		var r *sqlNode
		if r, err = p.and(); err == nil {
			l = &sqlNode{op: "or", kids: []*sqlNode{l, r}}
		}
	}
	return l, err
}

func (p *sqlParser) and() (*sqlNode, error) {
	l, err := p.not()
	for err == nil && p.accept("AND") {
		var r *sqlNode
		if r, err = p.not(); err == nil {
			l = &sqlNode{op: "and", kids: []*sqlNode{l, r}}
		}
	}
	return l, err
}

func (p *sqlParser) not() (*sqlNode, error) {
	if p.accept("NOT") {
		n, err := p.not()
		if err != nil {
			return nil, err
		}
		return &sqlNode{op: "not", kids: []*sqlNode{n}}, nil
	}
	return p.comparison()
}

func (p *sqlParser) comparison() (*sqlNode, error) {
	l, err := p.additive()
	if err != nil {
		return nil, err
	}
	for _, op := range []string{"=", "<>", ">=", "<=", ">", "<"} {
		if p.accept(op) {
			r, err := p.additive()
			if err != nil {
				return nil, err
			}
			return &sqlNode{op: op, kids: []*sqlNode{l, r}}, nil
		}
	}
	negate := false
	if p.peekOp("NOT") && p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tkOp &&
		(p.toks[p.pos+1].text == "LIKE" || p.toks[p.pos+1].text == "IN") {
		p.pos++
		negate = true
	}
	var n *sqlNode
	switch {
	case p.accept("LIKE"):
		if n, err = p.likeRest(l); err != nil {
			return nil, err
		}
	case p.accept("IN"):
		if !p.accept("(") {
			return nil, errSQL
		}
		n = &sqlNode{op: "in", kids: []*sqlNode{l}}
		for {
			e, err := p.additive()
			if err != nil {
				return nil, err
			}
			n.kids = append(n.kids, e)
			if !p.accept(",") {
				break
			}
		}
		if !p.accept(")") {
			return nil, errSQL
		}
	case !negate && p.peekOp("IS"):
		if !l.bare {
			return nil, errSQL
		}
		p.pos++
		isNot := p.accept("NOT")
		if !p.accept("NULL") {
			return nil, errSQL
		}
		n = &sqlNode{op: "isnull", kids: []*sqlNode{l}}
		if isNot {
			n = &sqlNode{op: "not", kids: []*sqlNode{n}}
		}
		return n, nil
	default:
		return l, nil
	}
	if negate {
		n = &sqlNode{op: "not", kids: []*sqlNode{n}}
	}
	return n, nil
}

func (p *sqlParser) stringLit() (string, bool) {
	if p.pos < len(p.toks) && p.toks[p.pos].kind == tkString {
		p.pos++
		return p.toks[p.pos-1].s, true
	}
	return "", false
}

func (p *sqlParser) likeRest(subject *sqlNode) (*sqlNode, error) {
	pattern, ok := p.stringLit()
	if !ok {
		return nil, errSQL
	}
	escape := rune(-1)
	if p.accept("ESCAPE") {
		e, ok := p.stringLit()
		if !ok || utf8.RuneCountInString(e) != 1 {
			return nil, errSQL
		}
		escape, _ = utf8.DecodeRuneInString(e)
	}
	lp, err := compileLike(pattern, escape)
	if err != nil {
		return nil, err
	}
	return &sqlNode{op: "like", kids: []*sqlNode{subject}, like: lp}, nil
}

func (p *sqlParser) additive() (*sqlNode, error) {
	l, err := p.multiplicative()
	for err == nil && (p.peekOp("+") || p.peekOp("-")) {
		op := p.toks[p.pos].text
		p.pos++
		var r *sqlNode
		if r, err = p.multiplicative(); err == nil {
			l = &sqlNode{op: op, kids: []*sqlNode{l, r}}
		}
	}
	return l, err
}

func (p *sqlParser) multiplicative() (*sqlNode, error) {
	l, err := p.unary()
	for err == nil && (p.peekOp("*") || p.peekOp("/") || p.peekOp("%")) {
		op := p.toks[p.pos].text
		p.pos++
		var r *sqlNode
		if r, err = p.unary(); err == nil {
			l = &sqlNode{op: op, kids: []*sqlNode{l, r}}
		}
	}
	return l, err
}

func (p *sqlParser) unary() (*sqlNode, error) {
	switch {
	case p.accept("+"):
		n, err := p.primary()
		if err != nil {
			return nil, err
		}
		return &sqlNode{op: "pos", kids: []*sqlNode{n}}, nil
	case p.accept("-"):
		n, err := p.primary()
		if err != nil {
			return nil, err
		}
		return &sqlNode{op: "neg", kids: []*sqlNode{n}}, nil
	}
	return p.primary()
}

func (p *sqlParser) primary() (*sqlNode, error) {
	if p.pos >= len(p.toks) {
		return nil, errSQL
	}
	t := p.toks[p.pos]
	switch t.kind {
	case tkInt:
		p.pos++
		return &sqlNode{op: "literal", val: t.i}, nil
	case tkFloat:
		p.pos++
		return &sqlNode{op: "literal", val: t.f}, nil
	case tkString, tkBinary:
		p.pos++
		return &sqlNode{op: "literal", val: t.s}, nil
	case tkBool:
		p.pos++
		return &sqlNode{op: "literal", val: t.b}, nil
	case tkIdent:
		p.pos++
		return &sqlNode{op: "ident", fld: t.fld, bare: true}, nil
	}
	switch {
	case p.accept("("):
		n, err := p.or()
		if err != nil || !p.accept(")") {
			return nil, errSQL
		}
		return &sqlNode{op: n.op, val: n.val, fld: n.fld, kids: n.kids, like: n.like, paren: true}, nil
	case p.accept("UTC"):
		if !p.accept("(") || !p.accept(")") {
			return nil, errSQL
		}
		return &sqlNode{op: "utc"}, nil
	}
	return nil, errSQL
}

// ---- LIKE --------------------------------------------------------------------

// likePattern is a compiled LIKE pattern: literal runes and wildcards.
type likePattern struct {
	elems []likeElem
	// simple patterns (no _, at most one %) match bytes, without the
	// subject length limit, as RabbitMQ does.
	simple bool
}

type likeElem struct {
	r   rune
	any bool // %
	one bool // _
}

func compileLike(pattern string, escape rune) (*likePattern, error) {
	lp := &likePattern{}
	percents, underscore := 0, false
	rs := []rune(pattern)
	for i := 0; i < len(rs); i++ {
		r := rs[i]
		if r == escape {
			if i+1 >= len(rs) {
				return nil, errSQL
			}
			i++
			if rs[i] < 32 || rs[i] == 127 {
				return nil, errSQL
			}
			lp.elems = append(lp.elems, likeElem{r: rs[i]})
			continue
		}
		switch r {
		case '%':
			percents++
			lp.elems = append(lp.elems, likeElem{any: true})
		case '_':
			underscore = true
			lp.elems = append(lp.elems, likeElem{one: true})
		default:
			if r < 32 || r == 127 {
				return nil, errSQL
			}
			lp.elems = append(lp.elems, likeElem{r: r})
		}
	}
	lp.simple = !underscore && percents <= 1
	return lp, nil
}

// match reports whether s matches: true, false or nil (unknown).
func (lp *likePattern) match(s string) any {
	if lp.simple {
		var pre, suf strings.Builder
		cur := &pre
		hasPct := false
		for _, e := range lp.elems {
			if e.any {
				cur, hasPct = &suf, true
				continue
			}
			cur.WriteRune(e.r)
		}
		if !hasPct {
			return s == pre.String()
		}
		p, q := pre.String(), suf.String()
		return len(s) >= len(p)+len(q) && strings.HasPrefix(s, p) && strings.HasSuffix(s, q)
	}
	if len(s) > sqlMaxLikeSubject || !utf8.ValidString(s) {
		return nil
	}
	return likeRunes(lp.elems, []rune(s))
}

func likeRunes(p []likeElem, s []rune) bool {
	// Iterative wildcard matching with backtracking on the last %.
	pi, si, star, mark := 0, 0, -1, 0
	for si < len(s) {
		switch {
		case pi < len(p) && !p[pi].any && (p[pi].one || p[pi].r == s[si]):
			pi++
			si++
		case pi < len(p) && p[pi].any:
			star, mark = pi, si
			pi++
		case star >= 0:
			pi = star + 1
			mark++
			si = mark
		default:
			return false
		}
	}
	for pi < len(p) && p[pi].any {
		pi++
	}
	return pi == len(p)
}

// ---- evaluation ----------------------------------------------------------------

// sqlMessage is what an expression reads: header priority, properties and
// application properties, as an AMQP 1.0 consumer would receive them.
type sqlMessage struct {
	priority any
	props    []any
	app      map[string]any
}

// sqlValue converts a decoded AMQP value to the expression's domain.
func sqlValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case bool:
		return x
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
		return int64(x)
	case float32:
		return float64(x)
	case float64:
		return x
	case char:
		return int64(x)
	case uint64:
		if x > math.MaxInt64 {
			return float64(x)
		}
		return int64(x)
	}
	if n, ok := integer(v); ok {
		return n
	}
	return v
}

func (n *sqlNode) eval(m *sqlMessage) any {
	switch n.op {
	case "literal":
		return n.val
	case "ident":
		switch n.fld.section {
		case "app":
			return sqlValue(m.app[n.fld.name])
		case "header":
			if m.priority == nil {
				return int64(sqlDefaultPrio)
			}
			return sqlValue(m.priority)
		}
		return sqlValue(field(m.props, propertyFields[n.fld.name]))
	case "utc":
		return time.Now().UnixMilli()
	case "and":
		switch n.kids[0].eval(m) {
		case true:
			if v, ok := n.kids[1].eval(m).(bool); ok {
				return v
			}
			return nil
		case false:
			return false
		}
		if n.kids[1].eval(m) == false {
			return false
		}
		return nil
	case "or":
		switch n.kids[0].eval(m) {
		case true:
			return true
		case false:
			if v, ok := n.kids[1].eval(m).(bool); ok {
				return v
			}
			return nil
		}
		if n.kids[1].eval(m) == true {
			return true
		}
		return nil
	case "not":
		if v, ok := n.kids[0].eval(m).(bool); ok {
			return !v
		}
		return nil
	case "=", "<>", ">", "<", ">=", "<=":
		return sqlCompare(n.op, n.kids[0].eval(m), n.kids[1].eval(m))
	case "+", "-", "*", "/", "%":
		return sqlArith(n.op, n.kids[0].eval(m), n.kids[1].eval(m))
	case "pos", "neg":
		v := n.kids[0].eval(m)
		switch x := v.(type) {
		case int64:
			if n.op == "neg" {
				if x == math.MinInt64 {
					return nil
				}
				return -x
			}
			return x
		case float64:
			if n.op == "neg" {
				return -x
			}
			return x
		}
		return nil
	case "in":
		v := n.kids[0].eval(m)
		if v == nil {
			return nil
		}
		for _, k := range n.kids[1:] {
			if sqlEqual(k.eval(m), v) {
				return true
			}
		}
		return false
	case "isnull":
		return n.kids[0].eval(m) == nil
	case "like":
		s, ok := n.kids[0].eval(m).(string)
		if !ok {
			return nil
		}
		return n.like.match(s)
	}
	return nil
}

func isNumber(v any) bool {
	switch v.(type) {
	case int64, float64:
		return true
	}
	return false
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case float64:
		return x
	}
	return 0
}

// sqlEqual is Erlang's ==: numbers across types, other values by value.
func sqlEqual(a, b any) bool {
	if isNumber(a) && isNumber(b) {
		ai, aok := a.(int64)
		bi, bok := b.(int64)
		if aok && bok {
			return ai == bi
		}
		return toFloat(a) == toFloat(b)
	}
	return a == b
}

func sqlCompare(op string, a, b any) any {
	if a == nil || b == nil {
		return nil
	}
	switch op {
	case "=":
		return sqlEqual(a, b)
	case "<>":
		return !sqlEqual(a, b)
	}
	var c int
	switch {
	case isNumber(a) && isNumber(b):
		ai, aok := a.(int64)
		bi, bok := b.(int64)
		switch {
		case aok && bok && ai < bi, !(aok && bok) && toFloat(a) < toFloat(b):
			c = -1
		case aok && bok && ai > bi, !(aok && bok) && toFloat(a) > toFloat(b):
			c = 1
		}
	default:
		as, aok := a.(string)
		bs, bok := b.(string)
		if !aok || !bok {
			return false
		}
		c = strings.Compare(as, bs)
	}
	switch op {
	case ">":
		return c > 0
	case "<":
		return c < 0
	case ">=":
		return c >= 0
	}
	return c <= 0
}

func sqlArith(op string, a, b any) any {
	if !isNumber(a) || !isNumber(b) {
		return nil
	}
	ai, aInt := a.(int64)
	bi, bInt := b.(int64)
	if op == "%" {
		if !aInt || !bInt || bi == 0 {
			return nil
		}
		if ai == math.MinInt64 && bi == -1 {
			return int64(0)
		}
		return ai % bi
	}
	if op == "/" {
		if toFloat(b) == 0 {
			return nil
		}
		return finite(toFloat(a) / toFloat(b))
	}
	if aInt && bInt {
		var r int64
		var overflow bool
		switch op {
		case "+":
			r = ai + bi
			overflow = (ai > 0 && bi > 0 && r < 0) || (ai < 0 && bi < 0 && r >= 0)
		case "-":
			r = ai - bi
			overflow = (ai >= 0 && bi < 0 && r < 0) || (ai < 0 && bi > 0 && r >= 0)
		case "*":
			r = ai * bi
			overflow = ai != 0 && (r/ai != bi || (ai == -1 && bi == math.MinInt64))
		}
		if overflow {
			return nil
		}
		return r
	}
	x, y := toFloat(a), toFloat(b)
	switch op {
	case "+":
		return finite(x + y)
	case "-":
		return finite(x - y)
	}
	return finite(x * y)
}

// finite turns what Erlang's float arithmetic refuses (badarith) into
// unknown.
func finite(f float64) any {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return nil
	}
	return f
}
