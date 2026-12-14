package auth

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// authService is a fake HTTP authentication service recording requests.
type authService struct {
	mu       sync.Mutex
	requests []recorded
	answer   func(path string, params url.Values) (int, string)
}

type recorded struct {
	method, path, contentType string
	params                    url.Values
	raw                       string
}

func (a *authService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw := r.URL.RawQuery
	if r.Method == http.MethodPost {
		b, _ := io.ReadAll(r.Body)
		raw = string(b)
	}
	params, _ := url.ParseQuery(raw)
	a.mu.Lock()
	a.requests = append(a.requests, recorded{r.Method, r.URL.Path, r.Header.Get("Content-Type"), params, raw})
	a.mu.Unlock()
	code, body := a.answer(r.URL.Path, params)
	w.WriteHeader(code)
	_, _ = io.WriteString(w, body)
}

func (a *authService) take() []recorded {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.requests
	a.requests = nil
	return r
}

func newAuthService(t *testing.T, answer func(path string, params url.Values) (int, string)) (*authService, string) {
	a := &authService{answer: answer}
	ts := httptest.NewServer(a)
	t.Cleanup(ts.Close)
	return a, ts.URL
}

func newStore(t *testing.T) *Store {
	s, err := New(t.TempDir(), []SeedUser{{Name: "guest", Password: "guest", VHost: "/"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

var remote = &net.TCPAddr{IP: net.ParseIP("10.1.2.3"), Port: 4000}

func TestHTTPBackendChain(t *testing.T) {
	svc, base := newAuthService(t, func(path string, p url.Values) (int, string) {
		switch path {
		case "/user":
			switch p.Get("username") {
			case "alice":
				return 200, "  ALLOW  management \n"
			case "broken":
				return 500, "boom"
			}
			return 200, "deny"
		case "/vhost":
			if p.Get("vhost") == "denied" {
				return 200, "deny"
			}
			return 200, "allow"
		case "/resource":
			if strings.HasPrefix(p.Get("name"), "error") {
				return 503, "unavailable"
			}
			if strings.HasPrefix(p.Get("name"), "forbidden") {
				return 200, "deny"
			}
			return 201, "allow"
		case "/topic":
			if strings.HasPrefix(p.Get("routing_key"), "ok") {
				return 200, "allow"
			}
			return 200, "deny"
		}
		return 404, ""
	})
	s := newStore(t)
	h := NewHTTPBackend(false, base+"/user", base+"/vhost", base+"/resource", base+"/topic", time.Second, 0)
	s.SetChain([]ChainEntry{{Authn: h, Authz: []Backend{h}}, {Authn: s.Internal(), Authz: []Backend{s.Internal()}}})

	name, ok := s.Login(LoginRequest{Username: "alice", Password: "pw", Remote: remote})
	if !ok || name != "alice" {
		t.Fatalf("alice login = %q %v", name, ok)
	}
	if s.IsInternal("alice") {
		t.Fatal("alice is internal")
	}
	// Only spaces are trimmed: the newline is a tag, as in RabbitMQ.
	if tags := s.Tags("alice"); len(tags) != 2 || tags[0] != "management" || tags[1] != "\n" {
		t.Fatalf("tags = %q", tags)
	}
	reqs := svc.take()
	if len(reqs) != 1 || reqs[0].method != "GET" || reqs[0].raw != "username=alice&password=pw" {
		t.Fatalf("user request = %+v", reqs)
	}

	if !s.HasVHostFrom("alice", "/", remote, nil) || s.HasVHostFrom("alice", "denied", remote, nil) {
		t.Fatal("vhost access")
	}
	reqs = svc.take()
	if reqs[0].raw != "username=alice&vhost=%2F&ip=10.1.2.3&tags=management+%0A" {
		t.Fatalf("vhost request = %q", reqs[0].raw)
	}

	if !s.Can("alice", "/", "queue", "q1", "configure") || s.Can("alice", "/", "exchange", "forbidden-x", "write") {
		t.Fatal("resource access")
	}
	reqs = svc.take()
	if reqs[0].raw != "username=alice&vhost=%2F&resource=queue&name=q1&permission=configure&tags=management+%0A" {
		t.Fatalf("resource request = %q", reqs[0].raw)
	}
	ok, berr := s.Check("alice", "/", "queue", "error-q", "configure")
	if ok || berr == nil || berr.Backend != "rabbit_auth_backend_http" {
		t.Fatalf("error check = %v %+v", ok, berr)
	}
	msg := berr.Describe("configure access refused", 0)
	if !strings.HasPrefix(msg, "configure access refused, backend rabbit_auth_backend_http returned an error: {503,\n ") ||
		!strings.HasSuffix(msg, `<<"unavailable">>}`) {
		t.Fatalf("describe = %q", msg)
	}
	svc.take()

	if !s.CanTopic("alice", "/", "amq.topic", "ok.1", "write", nil) || s.CanTopic("alice", "/", "amq.topic", "no.1", "write", nil) {
		t.Fatal("topic access")
	}
	reqs = svc.take()
	want := "username=alice&vhost=%2F&resource=topic&name=amq.topic&permission=write&tags=management+%0A&routing_key=ok.1" +
		"&variable_map.username=alice&variable_map.vhost=%2F"
	if reqs[0].raw != want {
		t.Fatalf("topic request = %q", reqs[0].raw)
	}

	// Refusals and errors fall through to the internal backend.
	for _, u := range []string{"nobody", "broken"} {
		if _, ok := s.Login(LoginRequest{Username: u, Password: "x", Remote: remote}); ok {
			t.Fatalf("%s logged in", u)
		}
	}
	if name, ok := s.Login(LoginRequest{Username: "guest", Password: "guest", Remote: remote}); !ok || name != "guest" || !s.IsInternal("guest") {
		t.Fatal("guest login through the internal backend failed")
	}
	svc.take()
	if !s.Can("guest", "/", "queue", "x", "read") || len(svc.take()) != 0 {
		t.Fatal("internal user checks must not reach the HTTP service")
	}
}

func TestHTTPBackendPost(t *testing.T) {
	svc, base := newAuthService(t, func(string, url.Values) (int, string) { return 200, "allow administrator" })
	h := NewHTTPBackend(true, base+"/user", base+"/vhost", base+"/resource", base+"/topic", time.Second, 0)
	name, tags, _, err := h.Login(LoginRequest{Username: "a b", Password: "p&q", Extra: [][2]string{{"vhost", "/"}, {"client_id", "c"}, {"password", ""}}})
	if err != nil || name != "a b" || len(tags) != 1 || tags[0] != "administrator" {
		t.Fatalf("login = %q %q %v", name, tags, err)
	}
	reqs := svc.take()
	if reqs[0].method != "POST" || reqs[0].contentType != "application/x-www-form-urlencoded" ||
		reqs[0].raw != "username=a+b&vhost=%2F&client_id=c&password=p%26q" {
		t.Fatalf("request = %+v", reqs[0])
	}
}

func TestHTTPBackendBadAnswer(t *testing.T) {
	_, base := newAuthService(t, func(string, url.Values) (int, string) { return 200, "maybe" })
	h := NewHTTPBackend(false, base+"/user", base+"/vhost", base+"/resource", base+"/topic", time.Second, 0)
	if _, _, _, err := h.Login(LoginRequest{Username: "a", Password: "b"}); err == nil || err == ErrRefused {
		t.Fatalf("err = %v", err)
	}
}

func TestCacheBackend(t *testing.T) {
	svc, base := newAuthService(t, func(path string, p url.Values) (int, string) {
		if path == "/user" && p.Get("password") != "good" {
			return 200, "deny"
		}
		if path == "/resource" && p.Get("name") == "err" {
			return 500, ""
		}
		if path == "/resource" && p.Get("name") == "no" {
			return 200, "deny"
		}
		return 200, "allow"
	})
	h := NewHTTPBackend(false, base+"/user", base+"/vhost", base+"/resource", base+"/topic", time.Second, 0)
	c := NewCacheBackend(h, h, time.Minute, false)
	now := time.Now()
	c.now = func() time.Time { return now }
	s := newStore(t)
	s.SetChain([]ChainEntry{{Authn: c, Authz: []Backend{c}}})

	for range 3 {
		if _, ok := s.Login(LoginRequest{Username: "u", Password: "good"}); !ok {
			t.Fatal("login failed")
		}
		s.Can("u", "/", "queue", "q", "read")
		s.Can("u", "/", "queue", "no", "read")
		s.Can("u", "/", "queue", "err", "read")
		if _, ok := s.Login(LoginRequest{Username: "u", Password: "bad"}); ok {
			t.Fatal("bad password accepted")
		}
	}
	// Successes are cached; refusals (cache_refusals = false) and errors
	// are not: 1 login + 1 read + 3 refusals + 3 errors + 3 bad logins.
	if n := len(svc.take()); n != 11 {
		t.Fatalf("%d requests, want 11", n)
	}
	now = now.Add(time.Minute + time.Millisecond)
	s.Login(LoginRequest{Username: "u", Password: "good"})
	if n := len(svc.take()); n != 1 {
		t.Fatalf("%d requests after expiry, want 1", n)
	}

	c2 := NewCacheBackend(h, h, time.Minute, true)
	s.SetChain([]ChainEntry{{Authn: c2, Authz: []Backend{c2}}})
	for range 3 {
		s.Login(LoginRequest{Username: "u", Password: "bad"})
	}
	if n := len(svc.take()); n != 1 {
		t.Fatalf("%d requests with cache_refusals, want 1", n)
	}
}
