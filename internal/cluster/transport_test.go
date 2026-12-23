package cluster

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/raft"
)

type net3 struct {
	mu    sync.Mutex
	addrs map[string]string
}

func (n *net3) resolve(node string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if a, ok := n.addrs[node]; ok {
		return a
	}
	return "127.0.0.1:1"
}

func (n *net3) start(t *testing.T, node, cookie string) *Transport {
	t.Helper()
	tr := New(Config{Node: node, Cookie: cookie, Listen: "127.0.0.1:0", Resolve: n.resolve, TickTime: time.Second})
	if err := tr.Start(); err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	n.addrs[node] = tr.Addr().String()
	n.mu.Unlock()
	t.Cleanup(tr.Close)
	return tr
}

func TestCallsAndCasts(t *testing.T) {
	n := &net3{addrs: map[string]string{}}
	a := n.start(t, "rabbit@a", "secret")
	b := n.start(t, "rabbit@b", "secret")
	b.HandleCall("echo", func(from string, req []byte) ([]byte, error) {
		return append([]byte(from+":"), req...), nil
	})
	b.HandleCall("fail", func(string, []byte) ([]byte, error) { return nil, errors.New("no such queue") })
	var mu sync.Mutex
	var got []string
	b.HandleCast("seq", func(from string, p []byte) {
		mu.Lock()
		got = append(got, string(p))
		mu.Unlock()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := a.Call(ctx, "rabbit@b", "echo", []byte("hi"))
	if err != nil || string(out) != "rabbit@a:hi" {
		t.Fatalf("%q %v", out, err)
	}
	if _, err := a.Call(ctx, "rabbit@b", "fail", nil); err == nil || err.Error() != "no such queue" {
		t.Fatalf("remote error: %v", err)
	}
	if _, err := a.Call(ctx, "rabbit@b", "nope", nil); err == nil {
		t.Fatal("unknown call answered")
	}
	// Local calls run the handler directly.
	if out, err := b.Call(ctx, "rabbit@b", "echo", []byte("x")); err != nil || string(out) != "rabbit@b:x" {
		t.Fatalf("local call: %q %v", out, err)
	}
	for i := 0; i < 2000; i++ {
		if err := a.Cast(ctx, "rabbit@b", "seq", []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 2000 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2000 {
		t.Fatalf("%d casts arrived", len(got))
	}
	for i, s := range got {
		if s != fmt.Sprint(i) {
			t.Fatalf("cast %d arrived as %s", i, s)
		}
	}
}

func TestRaftMessages(t *testing.T) {
	n := &net3{addrs: map[string]string{}}
	a := n.start(t, "rabbit@a", "c")
	b := n.start(t, "rabbit@b", "c")
	got := make(chan raft.Message, 1)
	b.HandleRaft(func(from, group string, m raft.Message) {
		if from == "rabbit@a" && group == "meta" {
			got <- m
		}
	})
	m := raft.Message{Type: raft.MsgApp, From: "rabbit@a", To: "rabbit@b", Term: 3, Index: 7, LogTerm: 2, Commit: 6,
		Entries:  []raft.Entry{{Index: 8, Term: 3, Data: []byte("cmd")}},
		Snapshot: &raft.Snapshot{Index: 5, Term: 2, Membership: raft.Membership{Voters: []string{"rabbit@a"}}, Data: []byte("s")}}
	a.SendRaft("meta", []raft.Message{m})
	select {
	case r := <-got:
		if r.Term != 3 || r.Index != 7 || len(r.Entries) != 1 || string(r.Entries[0].Data) != "cmd" ||
			r.Snapshot == nil || string(r.Snapshot.Data) != "s" || r.Snapshot.Membership.Voters[0] != "rabbit@a" {
			t.Fatalf("%+v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no message")
	}
}

func TestWrongCookie(t *testing.T) {
	n := &net3{addrs: map[string]string{}}
	a := n.start(t, "rabbit@a", "one")
	b := n.start(t, "rabbit@b", "two")
	b.HandleCall("x", func(string, []byte) ([]byte, error) { return nil, nil })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := a.Call(ctx, "rabbit@b", "x", nil); err == nil {
		t.Fatal("a node with another cookie was let in")
	}
	if a.Connected("rabbit@b") {
		t.Fatal("connected")
	}
}

func TestPeerUpDown(t *testing.T) {
	n := &net3{addrs: map[string]string{}}
	a := n.start(t, "rabbit@a", "c")
	events := make(chan string, 16)
	a.OnPeer(func(node string, up bool) { events <- fmt.Sprintf("%s %v", node, up) })
	b := n.start(t, "rabbit@b", "c")
	a.Connect("rabbit@b")
	expect := func(want string) {
		t.Helper()
		select {
		case e := <-events:
			if e != want {
				t.Fatalf("got %s, want %s", e, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no %s event", want)
		}
	}
	expect("rabbit@b true")
	b.Close()
	expect("rabbit@b false")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := a.Call(ctx, "rabbit@b", "x", nil); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("call to a down node: %v", err)
	}
	// It comes back on another port.
	b2 := n.start(t, "rabbit@b", "c")
	b2.HandleCall("x", func(string, []byte) ([]byte, error) { return []byte("back"), nil })
	expect("rabbit@b true")
	if out, err := a.Call(context.Background(), "rabbit@b", "x", nil); err != nil || string(out) != "back" {
		t.Fatalf("%q %v", out, err)
	}
}

// testPKI makes a CA and certificates it signs for 127.0.0.1.
type testPKI struct {
	ca      *x509.Certificate
	key     *ecdsa.PrivateKey
	caPEM   []byte
	counter int64
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := x509.ParseCertificate(der)
	return &testPKI{ca: ca, key: key, caPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), counter: 1}
}

// config returns a mutual TLS configuration for a node of this CA.
func (p *testPKI) config(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p.counter++
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(p.counter), Subject: pkix.Name{CommonName: "node"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, p.ca, &key.PublicKey, p.key)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(p.ca)
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		RootCAs:      pool, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13,
	}
}

func (n *net3) startTLS(t *testing.T, node string, tc *tls.Config) *Transport {
	t.Helper()
	tr := New(Config{Node: node, Cookie: "secret", Listen: "127.0.0.1:0", Resolve: n.resolve, TickTime: time.Second, TLS: tc})
	if err := tr.Start(); err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	n.addrs[node] = tr.Addr().String()
	n.mu.Unlock()
	t.Cleanup(tr.Close)
	return tr
}

func callEcho(t *testing.T, from *Transport, to string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := from.Call(ctx, to, "echo", []byte("x"))
	return err
}

func TestTLSLinks(t *testing.T) {
	pki := newTestPKI(t)
	n := &net3{addrs: map[string]string{}}
	a := n.startTLS(t, "rabbit@a", pki.config(t))
	b := n.startTLS(t, "rabbit@b", pki.config(t))
	b.HandleCall("echo", func(from string, req []byte) ([]byte, error) { return req, nil })
	if err := callEcho(t, a, "rabbit@b"); err != nil {
		t.Fatalf("nodes of the same CA cannot talk: %v", err)
	}

	// A node whose certificate another CA signed is refused, in both
	// directions.
	other := newTestPKI(t)
	c := n.startTLS(t, "rabbit@c", other.config(t))
	c.HandleCall("echo", func(from string, req []byte) ([]byte, error) { return req, nil })
	if err := callEcho(t, a, "rabbit@c"); err == nil {
		t.Fatal("a reached a node with a certificate of another CA")
	}
	if err := callEcho(t, c, "rabbit@b"); err == nil {
		t.Fatal("a node with a certificate of another CA reached b")
	}

	// A node without TLS is refused too, and cannot reach a TLS node.
	d := n.start(t, "rabbit@d", "secret")
	d.HandleCall("echo", func(from string, req []byte) ([]byte, error) { return req, nil })
	if err := callEcho(t, a, "rabbit@d"); err == nil {
		t.Fatal("a reached a node without TLS")
	}
	if err := callEcho(t, d, "rabbit@b"); err == nil {
		t.Fatal("a node without TLS reached b")
	}
}
