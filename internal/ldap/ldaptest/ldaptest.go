// Package ldaptest is an in-memory LDAP server for tests: simple binds
// against userPassword and searches with presence or equality filters.
package ldaptest

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
)

// Entry is a directory entry; attribute names are matched case-insensitively.
type Entry struct {
	DN    string
	Attrs map[string][]string
}

// Server serves a fixed directory.
type Server struct {
	Entries []Entry

	ln    net.Listener
	mu    sync.Mutex
	conns []net.Conn
	// Binds counts bind requests.
	Binds int
}

// Start listens on a loopback port and serves until Close.
func Start(entries []Entry) (*Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &Server{Entries: entries, ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, c)
			s.mu.Unlock()
			go s.serve(c)
		}
	}()
	return s, nil
}

// Port is the listening port.
func (s *Server) Port() int { return s.ln.Addr().(*net.TCPAddr).Port }

// DropConnections closes the open connections, as a server restart would.
func (s *Server) DropConnections() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = nil
}

// Close stops the server.
func (s *Server) Close() {
	_ = s.ln.Close()
	s.DropConnections()
}

func (s *Server) find(dn string) *Entry {
	for i := range s.Entries {
		if strings.EqualFold(s.Entries[i].DN, dn) {
			return &s.Entries[i]
		}
	}
	return nil
}

func (e *Entry) get(attr string) []string {
	for k, v := range e.Attrs {
		if strings.EqualFold(k, attr) {
			return v
		}
	}
	if strings.EqualFold(attr, "objectClass") {
		return []string{"top"}
	}
	return nil
}

func (s *Server) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		tag, msg, err := readElement(r)
		if err != nil || tag != 0x30 {
			return
		}
		_, id, rest, err := element(msg)
		if err != nil {
			return
		}
		op, body, _, err := element(rest)
		if err != nil {
			return
		}
		var out [][]byte
		switch op {
		case 0x60: // bind
			out = append(out, s.bind(body))
		case 0x63: // search
			out = s.search(body)
		case 0x42: // unbind
			return
		default:
			return
		}
		for _, o := range out {
			if _, err := c.Write(seq(0x30, prim(0x02, id), o)); err != nil {
				return
			}
		}
	}
}

func result(tag byte, code int, diag string) []byte {
	return seq(tag, prim(0x0a, []byte{byte(code)}), octets(""), octets(diag))
}

func (s *Server) bind(body []byte) []byte {
	s.mu.Lock()
	s.Binds++
	s.mu.Unlock()
	_, _, rest, _ := element(body) // version
	_, dn, rest, _ := element(rest)
	_, pw, _, _ := element(rest)
	if len(dn) == 0 && len(pw) == 0 {
		return result(0x61, 0, "")
	}
	e := s.find(string(dn))
	if e == nil {
		return result(0x61, 49, "")
	}
	for _, p := range e.get("userPassword") {
		if p == string(pw) && p != "" {
			return result(0x61, 0, "")
		}
	}
	return result(0x61, 49, "")
}

func (s *Server) search(body []byte) [][]byte {
	_, base, rest, _ := element(body)
	_, scope, rest, _ := element(rest)
	for range 4 { // deref, size, time, typesOnly
		_, _, rest, _ = element(rest)
	}
	ftag, f, rest, _ := element(rest)
	_, al, _, _ := element(rest)
	var attrs []string
	for len(al) > 0 {
		var a []byte
		_, a, al, _ = element(al)
		attrs = append(attrs, string(a))
	}
	match := func(e *Entry) bool {
		switch ftag {
		case 0x87:
			return len(e.get(string(f))) > 0
		case 0xa3:
			_, a, v, _ := element(f)
			_, val, _, _ := element(v)
			for _, x := range e.get(string(a)) {
				if strings.EqualFold(x, string(val)) {
					return true
				}
			}
		}
		return false
	}
	b := strings.ToLower(string(base))
	if s.find(b) == nil {
		return [][]byte{result(0x65, 32, "")}
	}
	var out [][]byte
	for i := range s.Entries {
		e := &s.Entries[i]
		dn := strings.ToLower(e.DN)
		in := false
		switch scope[0] {
		case 0:
			in = dn == b
		case 1:
			in = strings.HasSuffix(dn, ","+b) && !strings.Contains(strings.TrimSuffix(dn, ","+b), ",")
		default:
			in = dn == b || strings.HasSuffix(dn, ","+b)
		}
		if !in || !match(e) {
			continue
		}
		var pa [][]byte
		for _, a := range attrs {
			vals := e.get(a)
			if len(vals) == 0 || strings.EqualFold(a, "userPassword") {
				continue
			}
			var vs [][]byte
			for _, v := range vals {
				vs = append(vs, octets(v))
			}
			pa = append(pa, seq(0x30, octets(a), seq(0x31, vs...)))
		}
		out = append(out, seq(0x64, octets(e.DN), seq(0x30, pa...)))
	}
	return append(out, result(0x65, 0, ""))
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

func element(b []byte) (byte, []byte, []byte, error) {
	if len(b) < 2 {
		return 0, nil, nil, io.ErrUnexpectedEOF
	}
	tag := b[0]
	n, hdr := int(b[1]), 2
	if n&0x80 != 0 {
		k := n & 0x7f
		if k == 0 || k > 4 || len(b) < 2+k {
			return 0, nil, nil, errors.New("bad length")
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
			return 0, nil, errors.New("bad length")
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
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, err
	}
	return tag, buf, nil
}
