package mgmt

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/config"
	"github.com/rroblf01/bunnymq/internal/model"
	"github.com/rroblf01/bunnymq/internal/store"
)

func setup(t *testing.T) (*Server, *broker.Broker) {
	t.Helper()
	dir := t.TempDir()
	au, err := auth.New(dir, []auth.SeedUser{{Name: "guest", Password: "guest", VHost: "/", Tags: []string{auth.TagAdministrator}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := broker.New(broker.Config{DefaultVHost: "/", SyncWrites: false}, st, au)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.DataDir = dir
	t.Cleanup(b.Close)
	s := &Server{Broker: b, Config: cfg, Version: "test"}
	return s, b
}

func request(t *testing.T, ts *httptest.Server, method, path string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, ts.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("guest", "guest")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	return res, body
}

func TestOverviewAndQueues(t *testing.T) {
	s, b := setup(t)
	defer b.Close()
	v, _ := b.VHost("/")
	if _, err := v.DeclareQueue("mq", false, false, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Publish("", "mq", &model.Message{Body: []byte("hi")}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	res, body := request(t, ts, "GET", "/api/overview")
	if res.StatusCode != 200 {
		t.Fatalf("overview status=%d body=%s", res.StatusCode, body)
	}
	if !strings.Contains(string(body), "BunnyMQ") {
		t.Fatalf("overview body=%s", body)
	}
	res, body = request(t, ts, "GET", "/api/queues/%2F/mq")
	if res.StatusCode != 200 {
		t.Fatalf("queue status=%d body=%s", res.StatusCode, body)
	}
	var q map[string]any
	if err := json.Unmarshal(body, &q); err != nil {
		t.Fatal(err)
	}
	if q["name"] != "mq" {
		t.Fatalf("queue=%#v", q)
	}
	res, body = request(t, ts, "GET", "/api/definitions")
	if res.StatusCode != 200 || !strings.Contains(string(body), "\"queues\"") {
		t.Fatalf("definitions status=%d body=%s", res.StatusCode, body)
	}
}

func TestManagementAuth(t *testing.T) {
	s, b := setup(t)
	defer b.Close()
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	res, err := http.Get(ts.URL + "/api/overview")
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status=%d", res.StatusCode)
	}
	_ = res.Body.Close()
}

func TestQueueGetMessages(t *testing.T) {
	s, b := setup(t)
	defer b.Close()
	v, _ := b.VHost("/")
	if _, err := v.DeclareQueue("getq", false, false, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Publish("", "getq", &model.Message{Body: []byte("payload")}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	req, _ := http.NewRequest("POST", ts.URL+"/api/queues/%2F/getq/get", strings.NewReader(`{"count":1,"ackmode":"ack_requeue_true","encoding":"string"}`))
	req.SetBasicAuth("guest", "guest")
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("status=%d body=%s", res.StatusCode, body)
	}
	if !strings.Contains(string(body), "payload") {
		t.Fatalf("body=%s", body)
	}
	if ready, _ := func() (int, int) { q, _ := v.Queue("getq"); return q.Depth() }(); ready != 1 {
		t.Fatalf("requeue did not preserve message: ready=%d", ready)
	}
}

func TestPolicyCRUD(t *testing.T) {
	s, b := setup(t)
	defer b.Close()
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	body := `{"pattern":"^app\\.","apply-to":"queues","priority":1,"definition":{"max-length":3}}`
	req, _ := http.NewRequest("PUT", ts.URL+"/api/policies/%2F/limit", strings.NewReader(body))
	req.SetBasicAuth("guest", "guest")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("put status=%d", res.StatusCode)
	}
	_, data := request(t, ts, "GET", "/api/policies")
	if !strings.Contains(string(data), "limit") || !strings.Contains(string(data), "max-length") {
		t.Fatalf("policies=%s", data)
	}
	req, _ = http.NewRequest("DELETE", ts.URL+"/api/policies/%2F/limit", nil)
	req.SetBasicAuth("guest", "guest")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status=%d", res.StatusCode)
	}
}

func TestProtocolViews(t *testing.T) {
	s, b := setup(t)
	defer b.Close()
	v, _ := b.VHost("/")
	if _, err := v.DeclareQueue("mqtt-subscription-client-qos1", false, false, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	connID := b.RegisterConnection(broker.ConnectionInfo{
		Protocol: "MQTT 5.0", User: "guest", VHost: "/", State: "running",
		Details: map[string]any{"client_id": "client", "clean_session": true, "keep_alive": 60},
	})
	b.RegisterSubscription(broker.SubscriptionInfo{
		Protocol: "MQTT", ConnectionID: connID, User: "guest", VHost: "/",
		Queue: "mqtt-subscription-client-qos1", Destination: "sensors/#", ConsumerTag: "tag",
	})
	b.RegisterSubscription(broker.SubscriptionInfo{
		Protocol: "STOMP", ConnectionID: connID, User: "guest", VHost: "/",
		Queue: "mqtt-subscription-client-qos1", Destination: "/queue/x", ConsumerTag: "stomp-1",
	})
	b.RegisterSubscription(broker.SubscriptionInfo{
		Protocol: "AMQP 1.0", ConnectionID: connID, User: "guest", VHost: "/",
		Queue: "mqtt-subscription-client-qos1", Destination: "/queues/x", ConsumerTag: "link-1",
	})
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	_, body := request(t, ts, "GET", "/api/mqtt/sessions")
	if !strings.Contains(string(body), "sensors/#") || !strings.Contains(string(body), "client") {
		t.Fatalf("mqtt=%s", body)
	}
	_, body = request(t, ts, "GET", "/api/stomp/subscriptions")
	if !strings.Contains(string(body), "/queue/x") {
		t.Fatalf("stomp=%s", body)
	}
	_, body = request(t, ts, "GET", "/api/amqp10/links")
	if !strings.Contains(string(body), "/queues/x") {
		t.Fatalf("amqp10=%s", body)
	}
}

func requestAs(t *testing.T, ts *httptest.Server, user, pass, method, path, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth(user, pass)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res
}

func TestManagementTagsAreEnforced(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	perms := []auth.Permission{{VHost: "/", Configure: ".*", Write: ".*", Read: ".*"}}
	if err := b.Auth().Add("app", "app", nil, perms); err != nil {
		t.Fatal(err)
	}
	if err := b.Auth().Add("viewer", "viewer", []string{auth.TagManagement}, perms); err != nil {
		t.Fatal(err)
	}
	if res := requestAs(t, ts, "app", "app", "GET", "/api/overview", ""); res.StatusCode != 401 {
		t.Fatalf("user without tags: status %d, want 401", res.StatusCode)
	}
	if res := requestAs(t, ts, "viewer", "viewer", "GET", "/api/queues", ""); res.StatusCode != 200 {
		t.Fatalf("management user listing queues: status %d", res.StatusCode)
	}
	if res := requestAs(t, ts, "viewer", "viewer", "PUT", "/api/users/evil", `{"password":"x","tags":"administrator"}`); res.StatusCode != 401 {
		t.Fatalf("management user creating an administrator: status %d, want 401", res.StatusCode)
	}
	if _, ok := b.Auth().Get("evil"); ok {
		t.Fatal("non-administrator created a user")
	}
}

func TestUserAndPermissionEndpoints(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	if res := requestAs(t, ts, "guest", "guest", "PUT", "/api/users/svc", `{"password":"pw","tags":"monitoring,management"}`); res.StatusCode != 201 {
		t.Fatalf("create user: status %d", res.StatusCode)
	}
	u, _ := b.Auth().Get("svc")
	if len(u.Tags) != 2 || len(u.Permissions) != 0 {
		t.Fatalf("created user tags=%v permissions=%v: PUT /api/users must not grant permissions", u.Tags, u.Permissions)
	}
	if res := requestAs(t, ts, "guest", "guest", "PUT", "/api/permissions/%2F/svc", `{"configure":"","write":"^svc","read":".*"}`); res.StatusCode != 201 {
		t.Fatalf("set permissions: status %d", res.StatusCode)
	}
	if !b.Auth().Can("svc", "/", "queue", "svc.queue", "write") || b.Auth().Can("svc", "/", "queue", "other", "write") {
		t.Fatal("permissions were not applied")
	}
	if res := requestAs(t, ts, "guest", "guest", "DELETE", "/api/permissions/%2F/svc", ""); res.StatusCode != 204 {
		t.Fatalf("delete permissions: status %d", res.StatusCode)
	}
	if b.Auth().HasVHost("svc", "/") {
		t.Fatal("permissions were not revoked")
	}
}

func TestImportRabbitMQDefinitionsUsers(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	// "guest" hashed by RabbitMQ with rabbit_password_hashing_sha256.
	defs := `{"users":[{"name":"imported","password_hash":"%s","hashing_algorithm":"rabbit_password_hashing_sha256","tags":"administrator"}],
	"permissions":[{"user":"imported","vhost":"/","configure":".*","write":".*","read":".*"}]}`
	hash := rabbitHash("guest")
	if res := requestAs(t, ts, "guest", "guest", "POST", "/api/definitions", strings.Replace(defs, "%s", hash, 1)); res.StatusCode/100 != 2 {
		t.Fatalf("import: status %d", res.StatusCode)
	}
	if !b.Auth().Authenticate("imported", "guest", fakeAddr{}) {
		t.Fatal("imported RabbitMQ user cannot log in with its password")
	}
	if !b.Auth().HasTag("imported", auth.TagAdministrator) || !b.Auth().HasVHost("imported", "/") {
		t.Fatal("imported tags or permissions missing")
	}
}

type fakeAddr struct{}

func (fakeAddr) Network() string { return "tcp" }
func (fakeAddr) String() string  { return "10.0.0.1:1234" }

func rabbitHash(password string) string {
	salt := []byte{1, 2, 3, 4}
	sum := sha256.Sum256(append(append([]byte(nil), salt...), password...))
	return base64.StdEncoding.EncodeToString(append(append([]byte(nil), salt...), sum[:]...))
}

// TestUIIsPublic checks that, like RabbitMQ, the UI's files load without
// credentials while the API still requires them.
func TestUIIsPublic(t *testing.T) {
	s, b := setup(t)
	defer b.Close()
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	for path, ctype := range map[string]string{
		"/":            "text/html",
		"/js/app.js":   "javascript",
		"/style.css":   "text/css",
		"/favicon.ico": "image/",
	} {
		res, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != 200 || !strings.Contains(res.Header.Get("Content-Type"), ctype) {
			t.Fatalf("%s: status=%d type=%q", path, res.StatusCode, res.Header.Get("Content-Type"))
		}
		if res.Header.Get("Content-Security-Policy") == "" || res.Header.Get("Cache-Control") != "no-cache" {
			t.Fatalf("%s: missing UI headers %v", path, res.Header)
		}
	}
	res, err := http.Get(ts.URL + "/api/overview")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("API without credentials: status=%d", res.StatusCode)
	}
	res, err = http.Post(ts.URL+"/", "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST /: status=%d", res.StatusCode)
	}
}
