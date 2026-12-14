// Package ldap is a minimal LDAP v3 client (RFC 4511) for the LDAP
// authentication backend: simple bind, search with equality and presence
// filters, StartTLS and LDAPS.
package ldap

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// Result codes (RFC 4511 section 4.1.9), with eldap's names.
var resultNames = map[int]string{
	1: "operationsError", 2: "protocolError", 3: "timeLimitExceeded", 4: "sizeLimitExceeded",
	7: "authMethodNotSupported", 8: "strongAuthRequired", 10: "referral", 11: "adminLimitExceeded",
	12: "unavailableCriticalExtension", 13: "confidentialityRequired", 14: "saslBindInProgress",
	16: "noSuchAttribute", 17: "undefinedAttributeType", 18: "inappropriateMatching",
	19: "constraintViolation", 20: "attributeOrValueExists", 21: "invalidAttributeSyntax",
	32: "noSuchObject", 33: "aliasProblem", 34: "invalidDNSyntax", 36: "aliasDereferencingProblem",
	48: "inappropriateAuthentication", 49: "invalidCredentials", 50: "insufficientAccessRights",
	51: "busy", 52: "unavailable", 53: "unwillingToPerform", 54: "loopDetect", 64: "namingViolation",
	65: "objectClassViolation", 66: "notAllowedOnNonLeaf", 67: "notAllowedOnRDN",
	68: "entryAlreadyExists", 69: "objectClassModsProhibited", 71: "affectsMultipleDSAs", 80: "other",
}

// ResultError is an LDAP result other than success.
type ResultError struct {
	Code    int
	Message string
}

func (e *ResultError) Error() string {
	if n, ok := resultNames[e.Code]; ok {
		return n
	}
	return fmt.Sprintf("resultCode %d", e.Code)
}

// ErrReferral is returned for a referral result, which is not followed.
var ErrReferral = errors.New("referrals_not_supported")

// Scopes.
const (
	ScopeBase     = 0
	ScopeOneLevel = 1
	ScopeSubtree  = 2
)

// Filter is a search filter.
type Filter struct {
	present  string
	attr     string
	value    string
	equality bool
}

// Present matches entries having an attribute.
func Present(attr string) Filter { return Filter{present: attr} }

// Equal matches entries whose attribute has a value.
func Equal(attr, value string) Filter { return Filter{attr: attr, value: value, equality: true} }

// Entry is a search result entry.
type Entry struct {
	DN         string
	Attributes map[string][]string
	// Order lists the attribute names as returned.
	Order []string
}

// Conn is a connection to an LDAP server.
type Conn struct {
	nc      net.Conn
	r       *bufio.Reader
	msgID   int64
	timeout time.Duration
}

// Dial connects to the first server that answers; useTLS selects LDAPS.
func Dial(servers []string, port int, useTLS bool, tlsConfig *tls.Config, timeout time.Duration) (*Conn, error) {
	dialTimeout := timeout
	if dialTimeout <= 0 {
		dialTimeout = 30 * time.Second
	}
	var last error = errors.New("no servers")
	for _, s := range servers {
		addr := net.JoinHostPort(s, fmt.Sprint(port))
		d := &net.Dialer{Timeout: dialTimeout}
		var nc net.Conn
		var err error
		if useTLS {
			cfg := tlsConfig.Clone()
			if cfg.ServerName == "" {
				cfg.ServerName = s
			}
			nc, err = tls.DialWithDialer(d, "tcp", addr, cfg)
		} else {
			nc, err = d.Dial("tcp", addr)
		}
		if err != nil {
			last = err
			continue
		}
		return &Conn{nc: nc, r: bufio.NewReader(nc), timeout: timeout}, nil
	}
	return nil, last
}

// Close unbinds and closes the connection.
func (c *Conn) Close() error {
	c.msgID++
	_ = c.write(seq(0x30, integer(0x02, c.msgID), []byte{0x42, 0x00}))
	return c.nc.Close()
}

// StartTLS upgrades the connection (RFC 4511 section 4.14).
func (c *Conn) StartTLS(cfg *tls.Config) error {
	req := seq(0x77, prim(0x80, []byte("1.3.6.1.4.1.1466.20037")))
	if _, err := c.call(req, 0x78, nil); err != nil {
		return err
	}
	tc := tls.Client(c.nc, cfg)
	if err := tc.Handshake(); err != nil {
		return err
	}
	c.nc, c.r = tc, bufio.NewReader(tc)
	return nil
}

// Bind performs a simple bind.
func (c *Conn) Bind(dn, password string) error {
	req := seq(0x60, integer(0x02, 3), octets(dn), prim(0x80, []byte(password)))
	_, err := c.call(req, 0x61, nil)
	return err
}

// Search runs a search; attrs selects the attributes returned.
func (c *Conn) Search(base string, scope int, filter Filter, attrs []string) ([]Entry, error) {
	var f []byte
	if filter.equality {
		f = seq(0xa3, octets(filter.attr), octets(filter.value))
	} else {
		f = prim(0x87, []byte(filter.present))
	}
	var al [][]byte
	for _, a := range attrs {
		al = append(al, octets(a))
	}
	req := seq(0x63, octets(base), integer(0x0a, int64(scope)), integer(0x0a, 0), integer(0x02, 0),
		integer(0x02, 0), []byte{0x01, 0x01, 0x00}, f, seq(0x30, al...))
	var entries []Entry
	_, err := c.call(req, 0x65, func(op byte, body []byte) error {
		if op == 0x73 { // continuation references are ignored, as by RabbitMQ
			return nil
		}
		if op != 0x64 {
			return fmt.Errorf("ldap: unexpected operation %#x", op)
		}
		e, err := parseEntry(body)
		if err != nil {
			return err
		}
		entries = append(entries, e)
		return nil
	})
	return entries, err
}

// call sends a request and reads responses until one with the done tag;
// other operations go to each.
func (c *Conn) call(req []byte, done byte, each func(op byte, body []byte) error) ([]byte, error) {
	c.msgID++
	id := c.msgID
	if err := c.write(seq(0x30, integer(0x02, id), req)); err != nil {
		return nil, err
	}
	var deferred error
	for {
		if c.timeout > 0 {
			_ = c.nc.SetReadDeadline(time.Now().Add(c.timeout))
		}
		tag, msg, err := readElement(c.r)
		if err != nil {
			return nil, err
		}
		if tag != 0x30 {
			return nil, errors.New("ldap: bad message")
		}
		_, idBytes, rest, err := element(msg)
		if err != nil {
			return nil, err
		}
		if decodeInt(idBytes) != id {
			continue
		}
		op, body, _, err := element(rest)
		if err != nil {
			return nil, err
		}
		if op != done {
			if each != nil && deferred == nil {
				deferred = each(op, body)
			}
			continue
		}
		if deferred != nil {
			return nil, deferred
		}
		code, diag, err := parseResult(body)
		if err != nil {
			return nil, err
		}
		switch code {
		case 0:
			return body, nil
		case 10:
			return nil, ErrReferral
		}
		return nil, &ResultError{Code: code, Message: diag}
	}
}

func (c *Conn) write(b []byte) error {
	if c.timeout > 0 {
		_ = c.nc.SetWriteDeadline(time.Now().Add(c.timeout))
	}
	_, err := c.nc.Write(b)
	return err
}

func parseResult(body []byte) (int, string, error) {
	_, code, rest, err := element(body)
	if err != nil {
		return 0, "", err
	}
	_, _, rest, err = element(rest) // matchedDN
	if err != nil {
		return 0, "", err
	}
	_, diag, _, err := element(rest)
	if err != nil {
		return 0, "", err
	}
	return int(decodeInt(code)), string(diag), nil
}

func parseEntry(body []byte) (Entry, error) {
	_, dn, rest, err := element(body)
	if err != nil {
		return Entry{}, err
	}
	e := Entry{DN: string(dn), Attributes: map[string][]string{}}
	_, attrs, _, err := element(rest)
	if err != nil {
		return e, err
	}
	for len(attrs) > 0 {
		var a []byte
		_, a, attrs, err = element(attrs)
		if err != nil {
			return e, err
		}
		_, name, vals, err := element(a)
		if err != nil {
			return e, err
		}
		_, set, _, err := element(vals)
		if err != nil {
			return e, err
		}
		var values []string
		for len(set) > 0 {
			var v []byte
			_, v, set, err = element(set)
			if err != nil {
				return e, err
			}
			values = append(values, string(v))
		}
		e.Order = append(e.Order, string(name))
		e.Attributes[string(name)] = values
	}
	return e, nil
}

// ---- BER ---------------------------------------------------------------

func length(n int) []byte {
	if n < 0x80 {
		return []byte{byte(n)}
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte(n)}, b...)
		n >>= 8
	}
	return append([]byte{0x80 | byte(len(b))}, b...)
}

func prim(tag byte, content []byte) []byte {
	return append(append([]byte{tag}, length(len(content))...), content...)
}

func seq(tag byte, items ...[]byte) []byte {
	var content []byte
	for _, it := range items {
		content = append(content, it...)
	}
	return prim(tag, content)
}

func octets(s string) []byte { return prim(0x04, []byte(s)) }

func integer(tag byte, n int64) []byte {
	var b []byte
	for {
		b = append([]byte{byte(n)}, b...)
		n >>= 8
		if (n == 0 && b[0]&0x80 == 0) || (n == -1 && b[0]&0x80 != 0) {
			break
		}
	}
	return prim(tag, b)
}

func decodeInt(b []byte) int64 {
	var n int64
	for i, c := range b {
		if i == 0 && c&0x80 != 0 {
			n = -1
		}
		n = n<<8 | int64(c)
	}
	return n
}

// element splits the first element off b.
func element(b []byte) (byte, []byte, []byte, error) {
	if len(b) < 2 {
		return 0, nil, nil, io.ErrUnexpectedEOF
	}
	tag := b[0]
	n, hdr := int(b[1]), 2
	if n&0x80 != 0 {
		k := n & 0x7f
		if k == 0 || k > 4 || len(b) < 2+k {
			return 0, nil, nil, errors.New("ldap: bad length")
		}
		n = 0
		for _, c := range b[2 : 2+k] {
			n = n<<8 | int(c)
		}
		hdr += k
	}
	if len(b) < hdr+n {
		return 0, nil, nil, io.ErrUnexpectedEOF
	}
	return tag, b[hdr : hdr+n], b[hdr+n:], nil
}

func readElement(r *bufio.Reader) (byte, []byte, error) {
	tag, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	l, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	n := int(l)
	if l&0x80 != 0 {
		k := int(l & 0x7f)
		if k == 0 || k > 4 {
			return 0, nil, errors.New("ldap: bad length")
		}
		n = 0
		for range k {
			c, err := r.ReadByte()
			if err != nil {
				return 0, nil, err
			}
			n = n<<8 | int(c)
		}
	}
	if n > 64<<20 {
		return 0, nil, errors.New("ldap: message too large")
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, err
	}
	return tag, buf, nil
}
