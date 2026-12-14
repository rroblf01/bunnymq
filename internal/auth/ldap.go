package auth

import (
	"crypto/tls"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/rroblf01/bunnymq/internal/erlterm"
	"github.com/rroblf01/bunnymq/internal/ldap"
)

// LDAPBackend is rabbitmq_auth_backend_ldap: users bind to an LDAP server
// with their password, and queries evaluated against the directory decide
// tags, vhost, resource and topic access.
type LDAPBackend struct {
	Servers     []string
	Port        int
	UseSSL      bool
	UseStartTLS bool
	TLS         *tls.Config
	// Timeout bounds each LDAP operation (0: none); IdleTimeout closes
	// pooled connections (0: one connection per operation; negative: never).
	Timeout     time.Duration
	IdleTimeout time.Duration

	UserBindPattern   string // empty: none
	UserDNPattern     string
	DNLookupAttribute string // empty: none
	DNLookupBase      string
	GroupLookupBase   string
	// DNLookupBind and OtherBind are as_user, anon or a DN and password.
	DNLookupBind, OtherBind LDAPBind

	VHostQuery, ResourceQuery, TopicQuery erlterm.Term
	// TagQueries are evaluated at login, in order.
	TagQueries []LDAPTagQuery

	mu   sync.Mutex
	idle map[bool][]pooledConn
}

// LDAPBind is a bind mode: AsUser, Anon, or a DN and password.
type LDAPBind struct {
	AsUser, Anon bool
	DN, Password string
}

// LDAPTagQuery is one tag query.
type LDAPTagQuery struct {
	Tag   string
	Query erlterm.Term
}

type pooledConn struct {
	c    *ldap.Conn
	used time.Time
}

// ldapState is the Identity state of an LDAP user.
type ldapState struct {
	dn, password string
}

// NewLDAPBackend returns a backend with RabbitMQ's defaults.
func NewLDAPBackend() *LDAPBackend {
	t := erlterm.Tuple{erlterm.Atom("constant"), erlterm.Atom("true")}
	return &LDAPBackend{
		Port: 389, UserDNPattern: "${username}", IdleTimeout: 300 * time.Second,
		DNLookupBind: LDAPBind{AsUser: true}, OtherBind: LDAPBind{AsUser: true},
		VHostQuery: t, ResourceQuery: t, TopicQuery: t,
		TagQueries: []LDAPTagQuery{{Tag: "administrator", Query: erlterm.Tuple{erlterm.Atom("constant"), erlterm.Atom("false")}}},
	}
}

func (l *LDAPBackend) Name() string { return "rabbit_auth_backend_ldap" }

// errLDAP is an LDAP backend error, reported as an Erlang atom or term.
type errLDAP string

func (e errLDAP) Error() string           { return string(e) }
func (e errLDAP) ErlangTerm(_ int) string { return string(e) }

const (
	errConnect  = errLDAP("ldap_connect_error")
	errBind     = errLDAP("ldap_bind_error")
	errEvaluate = errLDAP("ldap_evaluate_error")
)

// ---- connections -------------------------------------------------------

func (l *LDAPBackend) dial() (*ldap.Conn, error) {
	cfg := l.TLS
	if cfg == nil {
		cfg = &tls.Config{}
	}
	c, err := ldap.Dial(l.Servers, l.Port, l.UseSSL, cfg, l.Timeout)
	if err != nil {
		return nil, err
	}
	if l.UseStartTLS {
		cfg = cfg.Clone()
		if cfg.ServerName == "" && len(l.Servers) > 0 {
			cfg.ServerName = l.Servers[0]
		}
		if err := c.StartTLS(cfg); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (l *LDAPBackend) take(anon bool) (*ldap.Conn, error) {
	l.mu.Lock()
	for len(l.idle[anon]) > 0 {
		list := l.idle[anon]
		p := list[len(list)-1]
		l.idle[anon] = list[:len(list)-1]
		if l.IdleTimeout > 0 && time.Since(p.used) > l.IdleTimeout {
			_ = p.c.Close()
			continue
		}
		l.mu.Unlock()
		return p.c, nil
	}
	l.mu.Unlock()
	return l.dial()
}

func (l *LDAPBackend) give(anon bool, c *ldap.Conn) {
	if l.IdleTimeout == 0 {
		_ = c.Close()
		return
	}
	l.mu.Lock()
	if l.idle == nil {
		l.idle = map[bool][]pooledConn{}
	}
	l.idle[anon] = append(l.idle[anon], pooledConn{c, time.Now()})
	l.mu.Unlock()
}

// isConnError reports a broken connection, to be retried on a new one.
// Errors the backend makes itself (results, evaluation, refusals) are not.
func isConnError(err error) bool {
	if err == nil || err == ldap.ErrReferral || err == ErrBackendCrash || err == ErrRefused {
		return false
	}
	var re *ldap.ResultError
	var le errLDAP
	var qe *errQuery
	return !errors.As(err, &re) && !errors.As(err, &le) && !errors.As(err, &qe)
}

// withLDAP runs fn on a connection bound with creds (nil: anonymous), as
// with_ldap does: a refused bind is a refusal, other failures are errors.
func (l *LDAPBackend) withLDAP(creds *LDAPBind, fn func(c *ldap.Conn, dn string) (any, error)) (any, error) {
	if len(l.Servers) == 0 {
		return nil, errLDAP("no_ldap_servers_defined")
	}
	anon := creds == nil
	for range 10 {
		c, err := l.take(anon)
		if err != nil {
			return nil, errConnect
		}
		dn := ""
		if !anon {
			dn = creds.DN
			if err := c.Bind(creds.DN, creds.Password); err != nil {
				if isConnError(err) {
					_ = c.Close()
					continue
				}
				l.give(anon, c)
				var re *ldap.ResultError
				if errors.As(err, &re) && re.Code == 49 {
					return nil, ErrRefused
				}
				return nil, errBind
			}
		}
		v, err := fn(c, dn)
		if isConnError(err) {
			_ = c.Close()
			continue
		}
		l.give(anon, c)
		return v, err
	}
	return nil, errConnect
}

// ---- patterns ----------------------------------------------------------

type ldapArg struct {
	name string
	val  erlterm.Term
}

var varPattern = regexp.MustCompile(`\$\{([^${}]+)\}`)

// repl is the text a variable stands for; other values are ignored.
func repl(t erlterm.Term) string {
	if s, ok := erlterm.Text(t); ok {
		return s
	}
	return ""
}

// fill substitutes ${name} variables; unknown ones are kept.
func fill(pattern string, args []ldapArg, escape func(name, v string) string) string {
	return varPattern.ReplaceAllStringFunc(pattern, func(m string) string {
		name := m[2 : len(m)-1]
		for _, a := range args {
			if a.name == name {
				v := repl(a.val)
				if escape != nil {
					v = escape(name, v)
				}
				return v
			}
		}
		return m
	})
}

// escapeDNValue escapes an attribute value as RFC 4514 (RabbitMQ's
// rabbit_ldap_rfc4514:escape_value).
func escapeDNValue(v string) string {
	if v == "" {
		return ""
	}
	var b strings.Builder
	rs := []rune(v)
	for i, r := range rs {
		switch {
		case i == 0 && (r == ' ' || r == '#'):
			b.WriteString("\\" + string(r))
		case i == len(rs)-1 && r == ' ':
			b.WriteString("\\ ")
		case strings.ContainsRune(",+\"\\<>;\x00", r):
			b.WriteString("\\" + string(r))
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func fillDN(pattern string, args []ldapArg) string {
	return fill(pattern, args, func(name, v string) string {
		if name == "user_dn" {
			return v
		}
		return escapeDNValue(v)
	})
}

func escapeRE(v string) string {
	var b strings.Builder
	for _, c := range []byte(v) {
		if strings.IndexByte(`\^$.|?*+()[]{}-`, c) >= 0 {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	return b.String()
}

// adArgs splits DOMAIN\user names, as get_active_directory_args.
func adArgs(username string) []ldapArg {
	var parts []string
	for _, p := range strings.Split(username, "\\") {
		if p != "" {
			parts = append(parts, p)
		}
	}
	if len(parts) != 2 {
		return nil
	}
	return []ldapArg{{"ad_domain", erlterm.Binary(parts[0])}, {"ad_user", erlterm.Binary(parts[1])}}
}

func (l *LDAPBackend) fillRaw(pattern, username string) string {
	return fill(pattern, append([]ldapArg{{"username", erlterm.Binary(username)}}, adArgs(username)...), nil)
}

// fillDNWithUsername fills a DN pattern of a query: values are escaped, and
// AD arguments are dropped when the user part would need escaping.
func fillDNWithUsername(pattern string, args []ldapArg) string {
	var username string
	var others []ldapArg
	for _, a := range args {
		switch a.name {
		case "username":
			username = repl(a.val)
		case "ad_domain", "ad_user":
		default:
			others = append(others, a)
		}
	}
	all := []ldapArg{{"username", erlterm.Binary(username)}}
	if ad := adArgs(username); ad != nil {
		user := repl(ad[1].val)
		if !strings.Contains(user, "\\") && !strings.HasPrefix(escapeDNValue(user), "\\") {
			all = append(all, ad...)
		}
	}
	return fillDN(pattern, append(all, others...))
}

func (l *LDAPBackend) escapedUserDN(username string) string {
	return l.fillBindDN(l.UserDNPattern, username)
}

func (l *LDAPBackend) fillBindDN(pattern, username string) string {
	if strings.Contains(pattern, "=") {
		return fillDNWithUsername(pattern, []ldapArg{{"username", erlterm.Binary(username)}})
	}
	return l.fillRaw(pattern, username)
}

func (l *LDAPBackend) bindDN(username string) string {
	if l.UserBindPattern == "" {
		return l.escapedUserDN(username)
	}
	return l.fillBindDN(l.UserBindPattern, username)
}

// ---- login -------------------------------------------------------------

func (l *LDAPBackend) dnLookupWhen() string {
	switch {
	case l.DNLookupAttribute == "":
		return "never"
	case l.DNLookupBind.AsUser:
		return "postbind"
	}
	return "prebind"
}

func bindCreds(b LDAPBind) *LDAPBind {
	if b.Anon {
		return nil
	}
	return &b
}

// dnLookup finds a user's DN by attribute; anything but one entry falls
// back to the DN pattern.
func (l *LDAPBackend) dnLookup(c *ldap.Conn, username string) (string, error) {
	entries, err := c.Search(l.DNLookupBase, ldap.ScopeSubtree,
		ldap.Equal(l.DNLookupAttribute, l.fillRaw(l.UserDNPattern, username)), []string{"distinguishedName"})
	if err != nil {
		return "", err
	}
	if len(entries) == 1 {
		return entries[0].DN, nil
	}
	return l.escapedUserDN(username), nil
}

func (l *LDAPBackend) Login(req LoginRequest) (string, []string, any, error) {
	if req.Password == "" {
		return "", nil, nil, ErrRefused
	}
	var vhost string
	for _, e := range req.Extra {
		if e[0] == "vhost" {
			vhost = e[1]
		}
	}
	bind := &LDAPBind{DN: l.bindDN(req.Username), Password: req.Password}
	prebound := ""
	if l.dnLookupWhen() == "prebind" {
		v, err := l.withLDAP(bindCreds(l.DNLookupBind), func(c *ldap.Conn, _ string) (any, error) {
			return l.dnLookup(c, req.Username)
		})
		if err != nil {
			return "", nil, nil, err
		}
		prebound = v.(string)
		bind.DN = prebound
	}
	v, err := l.withLDAP(bind, func(c *ldap.Conn, _ string) (any, error) {
		dn := prebound
		if dn == "" {
			if l.dnLookupWhen() == "postbind" {
				var err error
				if dn, err = l.dnLookup(c, req.Username); err != nil {
					return nil, err
				}
			} else {
				dn = l.escapedUserDN(req.Username)
			}
		}
		st := &ldapState{dn: dn, password: req.Password}
		var tags []string
		run := func(c *ldap.Conn) error {
			args := []ldapArg{{"username", erlterm.Binary(req.Username)}, {"user_dn", erlterm.String(dn)}}
			if vhost != "" {
				args = append(args, ldapArg{"vhost", erlterm.Binary(vhost)})
			}
			args = append(args, adArgs(req.Username)...)
			for _, q := range l.TagQueries {
				if r, _ := l.evaluate(q.Query, args, st, c); r == true {
					tags = append(tags, q.Tag)
				}
			}
			return nil
		}
		if l.OtherBind.AsUser {
			_ = run(c)
		} else if _, err := l.withLDAP(bindCreds(l.OtherBind), func(c2 *ldap.Conn, _ string) (any, error) {
			return nil, run(c2)
		}); err != nil {
			return nil, err
		}
		return [2]any{st, tags}, nil
	})
	if err != nil {
		return "", nil, nil, err
	}
	res := v.([2]any)
	tags, _ := res[1].([]string)
	return req.Username, tags, res[0], nil
}

// ---- authorization -----------------------------------------------------

func (l *LDAPBackend) creds(st *ldapState) *LDAPBind {
	switch {
	case l.OtherBind.AsUser:
		return &LDAPBind{DN: st.dn, Password: st.password}
	case l.OtherBind.Anon:
		return nil
	}
	b := l.OtherBind
	return &b
}

// check evaluates an authorization query: true allows, anything else
// refuses; an evaluation that fails is an error.
func (l *LDAPBackend) check(id *Identity, q erlterm.Term, args []ldapArg) (bool, error) {
	st, ok := id.State.(*ldapState)
	if !ok {
		return false, errors.New("no LDAP state")
	}
	args = append(args, adArgs(id.Name)...)
	v, err := l.withLDAP(l.creds(st), func(c *ldap.Conn, _ string) (any, error) {
		r, err := l.evaluate(q, args, st, c)
		if err != nil {
			if isConnError(err) || err == ErrBackendCrash {
				return nil, err
			}
			return nil, errEvaluate
		}
		return r, nil
	})
	if err == ErrRefused {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	b, ok := v.(bool)
	if !ok {
		// A query whose result is not a boolean crashes RabbitMQ's check.
		return false, ErrBackendCrash
	}
	return b, nil
}

func identityArgs(id *Identity) []ldapArg {
	dn := ""
	if st, ok := id.State.(*ldapState); ok {
		dn = st.dn
	}
	return []ldapArg{{"username", erlterm.Binary(id.Name)}, {"user_dn", erlterm.String(dn)}}
}

func (l *LDAPBackend) VHost(id *Identity, vhost, _ string, ctx [][2]string) (bool, error) {
	args := append(identityArgs(id), ldapArg{"vhost", erlterm.Binary(vhost)}, ldapArg{"peeraddr", erlterm.Tuple{}})
	for _, kv := range ctx {
		args = append(args, ldapArg{kv[0], erlterm.Binary(kv[1])})
	}
	return l.check(id, l.VHostQuery, args)
}

func (l *LDAPBackend) Resource(id *Identity, vhost, kind, name, perm string) (bool, error) {
	args := append(identityArgs(id), ldapArg{"vhost", erlterm.Binary(vhost)}, ldapArg{"resource", erlterm.Atom(kind)},
		ldapArg{"name", erlterm.Binary(name)}, ldapArg{"permission", erlterm.Atom(perm)})
	return l.check(id, l.ResourceQuery, args)
}

func (l *LDAPBackend) Topic(id *Identity, vhost, exchange, perm, routingKey string, vars map[string]string) (bool, error) {
	args := append(identityArgs(id), ldapArg{"vhost", erlterm.Binary(vhost)}, ldapArg{"resource", erlterm.Atom("topic")},
		ldapArg{"name", erlterm.Binary(exchange)}, ldapArg{"permission", erlterm.Atom(perm)},
		ldapArg{"routing_key", erlterm.Binary(routingKey)})
	for k, v := range vars {
		args = append(args, ldapArg{"variable_map." + k, erlterm.Binary(v)})
	}
	return l.check(id, l.TopicQuery, args)
}

// ---- queries -----------------------------------------------------------

// errQuery is an evaluation failure, which RabbitMQ treats as false inside
// boolean operators.
type errQuery struct{ reason string }

func (e *errQuery) Error() string { return e.reason }

// evaluate evaluates a query; results are bool, string or []string.
func (l *LDAPBackend) evaluate(q erlterm.Term, args []ldapArg, st *ldapState, c *ldap.Conn) (any, error) {
	if s, ok := q.(erlterm.String); ok {
		return fill(string(s), args, nil), nil
	}
	if list, ok := q.(erlterm.List); ok {
		if s, ok := erlterm.Text(list); ok {
			return fill(s, args, nil), nil
		}
	}
	t, ok := q.(erlterm.Tuple)
	if !ok || len(t) == 0 {
		return nil, &errQuery{"unrecognised_query"}
	}
	op, _ := t[0].(erlterm.Atom)
	arg := func(i int) erlterm.Term {
		if i < len(t) {
			return t[i]
		}
		return nil
	}
	text := func(i int) (string, bool) { return erlterm.Text(arg(i)) }
	switch {
	case op == "constant" && len(t) == 2:
		b, ok := t[1].(erlterm.Atom)
		if !ok {
			return nil, &errQuery{"unrecognised_query"}
		}
		return b == "true", nil
	case op == "for" && len(t) == 2:
		cases, _ := t[1].(erlterm.List)
		for _, cs := range cases {
			ct, ok := cs.(erlterm.Tuple)
			if !ok || len(ct) != 3 {
				return nil, &errQuery{"unrecognised_query"}
			}
			name, _ := ct[0].(erlterm.Atom)
			var val erlterm.Term
			found := false
			for _, a := range args {
				if a.name == string(name) {
					val, found = a.val, true
					break
				}
			}
			if !found {
				return nil, &errQuery{"args_do_not_contain"}
			}
			if erlterm.Equal(val, ct[1]) {
				return l.evaluate(ct[2], args, st, c)
			}
		}
		return nil, &errQuery{"for_query_incomplete"}
	case op == "exists" && len(t) == 2:
		p, _ := text(1)
		return l.objectExists(c, fillDNWithUsername(p, args), ldap.Present("objectClass"))
	case op == "in_group" && (len(t) == 2 || len(t) == 3):
		p, _ := text(1)
		desc := "member"
		if len(t) == 3 {
			desc, _ = text(2)
		}
		return l.objectExists(c, fillDNWithUsername(p, args), ldap.Equal(desc, st.dn))
	case op == "in_group_nested" && len(t) >= 2 && len(t) <= 4:
		p, _ := text(1)
		desc, scope := "member", ldap.ScopeSubtree
		if len(t) >= 3 {
			desc, _ = text(2)
		}
		if len(t) == 4 {
			switch s, _ := t[3].(erlterm.Atom); s {
			case "subtree":
			case "singlelevel", "single_level", "onelevel", "one_level":
				scope = ldap.ScopeOneLevel
			default:
				return nil, &errQuery{"unrecognised_query"}
			}
		}
		base := l.GroupLookupBase
		if base == "" {
			base = l.DNLookupBase
		}
		return l.nestedGroup(c, desc, base, scope, st.dn, fillDNWithUsername(p, args), nil), nil
	case op == "not" && len(t) == 2:
		r, err := l.evaluate(t[1], args, st, c)
		b, ok := r.(bool)
		if err != nil || !ok {
			// RabbitMQ's evaluator crashes on 'not' of a non-boolean.
			return nil, ErrBackendCrash
		}
		return !b, nil
	case (op == "and" || op == "or") && len(t) == 2:
		qs, ok := t[1].(erlterm.List)
		if !ok {
			return nil, &errQuery{"unrecognised_query"}
		}
		// As RabbitMQ's folds: 'and' evaluates while the result is true,
		// 'or' while it is not; the last result is returned as is.
		var res any = op == "and"
		var resErr error
		for _, sq := range qs {
			if (op == "and") != (res == true && resErr == nil) {
				if op == "and" {
					res, resErr = false, nil
				}
				continue
			}
			res, resErr = l.evaluate(sq, args, st, c)
		}
		return res, resErr
	case op == "equals" && len(t) == 3:
		a, errA := l.evaluate(t[1], args, st, c)
		b, errB := l.evaluate(t[2], args, st, c)
		if errA != nil || errB != nil {
			return false, nil
		}
		return ldapEquals(a, b), nil
	case op == "match" && len(t) == 3:
		a, errA := l.evaluate(t[1], args, st, c)
		b, errB := l.evaluateRE(t[2], args, st, c)
		if errA != nil || errB != nil {
			return false, nil
		}
		return ldapMatch(a, b), nil
	case op == "string" && len(t) == 2:
		s, _ := text(1)
		return fill(s, args, nil), nil
	case op == "attribute" && len(t) == 3:
		p, _ := text(1)
		name, _ := text(2)
		return l.attribute(c, fillDNWithUsername(p, args), name)
	}
	return nil, &errQuery{"unrecognised_query"}
}

func (l *LDAPBackend) evaluateRE(q erlterm.Term, args []ldapArg, st *ldapState, c *ldap.Conn) (any, error) {
	pattern := ""
	switch v := q.(type) {
	case erlterm.String:
		pattern = string(v)
	case erlterm.List:
		s, ok := erlterm.Text(v)
		if !ok {
			return l.evaluate(q, args, st, c)
		}
		pattern = s
	case erlterm.Tuple:
		if a, _ := v[0].(erlterm.Atom); a == "string" && len(v) == 2 {
			pattern, _ = erlterm.Text(v[1])
		} else {
			return l.evaluate(q, args, st, c)
		}
	default:
		return l.evaluate(q, args, st, c)
	}
	return fill(pattern, args, func(_, v string) string { return escapeRE(v) }), nil
}

func ldapEquals(a, b any) bool {
	if as, ok := a.(string); ok {
		if bs, ok := b.(string); ok {
			return as == bs
		}
		if bl, ok := b.([]string); ok {
			return contains(bl, as)
		}
	}
	if al, ok := a.([]string); ok {
		if bs, ok := b.(string); ok {
			return contains(al, bs)
		}
		if bl, ok := b.([]string); ok {
			if len(al) != len(bl) {
				return false
			}
			for i := range al {
				if al[i] != bl[i] {
					return false
				}
			}
			return true
		}
	}
	if ab, ok := a.(bool); ok {
		bb, ok := b.(bool)
		return ok && ab == bb
	}
	return false
}

func reMatch(s, pattern string) bool {
	re, err := regexp.Compile(pattern)
	return err == nil && re.MatchString(s)
}

func ldapMatch(a, b any) bool {
	switch x := a.(type) {
	case string:
		switch y := b.(type) {
		case string:
			return reMatch(x, y)
		case []string:
			for _, p := range y {
				if reMatch(x, p) {
					return true
				}
			}
		}
	case []string:
		if y, ok := b.(string); ok {
			for _, s := range x {
				if reMatch(s, y) {
					return true
				}
			}
		}
	}
	return false
}

func (l *LDAPBackend) objectExists(c *ldap.Conn, dn string, f ldap.Filter) (any, error) {
	entries, err := c.Search(dn, ldap.ScopeBase, f, []string{"objectClass"})
	if err != nil {
		return nil, err
	}
	return len(entries) > 0, nil
}

func (l *LDAPBackend) attribute(c *ldap.Conn, dn, name string) (any, error) {
	entries, err := c.Search(dn, ldap.ScopeSubtree, ldap.Present("objectClass"), []string{name})
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		switch v := e.Attributes[name]; len(v) {
		case 0:
		case 1:
			return v[0], nil
		default:
			return v, nil
		}
	}
	return nil, &errQuery{"not_found"}
}

func (l *LDAPBackend) nestedGroup(c *ldap.Conn, desc, base string, scope int, current, target string, path []string) bool {
	for _, p := range path {
		if strings.EqualFold(p, current) {
			return false
		}
	}
	entries, err := c.Search(base, scope, ldap.Equal(desc, current), []string{"dn"})
	if err != nil {
		return false
	}
	for _, e := range entries {
		if strings.EqualFold(e.DN, target) {
			return true
		}
	}
	next := append([]string{current}, path...)
	for _, e := range entries {
		if l.nestedGroup(c, desc, base, scope, e.DN, target, next) {
			return true
		}
	}
	return false
}

// ParseLDAPQuery parses a query of rabbitmq.conf, written as an Erlang
// term. Like RabbitMQ's parse_query, only some forms are accepted at the
// top level; nested queries may use any form.
func ParseLDAPQuery(s string) (erlterm.Term, error) {
	t, err := erlterm.Parse(strings.TrimSpace(s))
	if err != nil {
		return nil, fmt.Errorf("invalid query: %w", err)
	}
	if _, ok := t.(erlterm.List); ok {
		return t, nil
	}
	if tu, ok := t.(erlterm.Tuple); ok && len(tu) > 0 {
		op, _ := tu[0].(erlterm.Atom)
		isList := false
		if len(tu) == 2 {
			_, isList = tu[1].(erlterm.List)
		}
		switch {
		case op == "constant" && len(tu) == 2 && (tu[1] == erlterm.Atom("true") || tu[1] == erlterm.Atom("false")),
			op == "in_group" && len(tu) == 2,
			op == "in_group_nested" && len(tu) == 3,
			(op == "for" || op == "and" || op == "or") && isList,
			op == "not" && len(tu) == 2,
			(op == "equals" || op == "match") && len(tu) == 3:
			return t, nil
		}
	}
	return nil, fmt.Errorf("invalid query: %s is not accepted at the top level", s)
}

// ParseLDAPTagQueries parses auth_ldap.queries.tags: a list of {Tag, Query}.
func ParseLDAPTagQueries(s string) ([]LDAPTagQuery, error) {
	t, err := ParseLDAPQuery(s)
	if err != nil {
		return nil, err
	}
	list, ok := t.(erlterm.List)
	if !ok {
		return nil, errors.New("invalid query: expected a list of {Tag, Query}")
	}
	var out []LDAPTagQuery
	for _, e := range list {
		tq, ok := e.(erlterm.Tuple)
		if !ok || len(tq) != 2 {
			return nil, errors.New("invalid query: expected {Tag, Query}")
		}
		tag, ok := erlterm.Text(tq[0])
		if !ok {
			return nil, errors.New("invalid query: bad tag")
		}
		out = append(out, LDAPTagQuery{Tag: tag, Query: tq[1]})
	}
	return out, nil
}
