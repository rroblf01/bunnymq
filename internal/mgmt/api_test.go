package mgmt

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
)

// call performs a request as guest and decodes a JSON answer into out (when
// non-nil). It returns the response with its body consumed.
func call(t *testing.T, ts *httptest.Server, method, path, body string, out any) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("guest", "guest")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			t.Fatalf("%s %s: %v (body %s)", method, path, err, data)
		}
	}
	return res
}

func expectStatus(t *testing.T, res *http.Response, want int) {
	t.Helper()
	if res.StatusCode != want {
		t.Fatalf("%s %s: status %d, want %d", res.Request.Method, res.Request.URL.Path, res.StatusCode, want)
	}
}

func TestVHostEndpoints(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	expectStatus(t, call(t, ts, "PUT", "/api/vhosts/dev", `{"description":"Development","tags":"a,b","default_queue_type":"classic"}`, nil), 201)
	expectStatus(t, call(t, ts, "PUT", "/api/vhosts/dev", `{"description":"Dev"}`, nil), 204)
	var vh map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/vhosts/dev", "", &vh), 200)
	if vh["description"] != "Dev" || vh["name"] != "dev" {
		t.Fatalf("vhost = %v", vh)
	}
	if !b.Auth().HasVHost("guest", "dev") {
		t.Fatal("the creating user was not granted permissions on the new vhost")
	}
	var perms []map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/vhosts/dev/permissions", "", &perms), 200)
	if len(perms) != 1 || perms[0]["user"] != "guest" {
		t.Fatalf("permissions = %v", perms)
	}
	var list []map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/vhosts", "", &list), 200)
	if len(list) != 2 || list[0]["name"] != "/" || list[1]["name"] != "dev" {
		t.Fatalf("vhosts = %v", list)
	}
	expectStatus(t, call(t, ts, "DELETE", "/api/vhosts/dev", "", nil), 204)
	var errBody map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/vhosts/dev", "", &errBody), 404)
	if errBody["error"] != "Object Not Found" || errBody["reason"] != "Not Found" {
		t.Fatalf("404 body = %v", errBody)
	}
}

func TestExchangeBindingAndPublishEndpoints(t *testing.T) {
	s, _ := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	expectStatus(t, call(t, ts, "PUT", "/api/exchanges/%2F/orders", `{"type":"topic"}`, nil), 201)
	expectStatus(t, call(t, ts, "PUT", "/api/exchanges/%2F/orders", `{"type":"topic"}`, nil), 204)
	expectStatus(t, call(t, ts, "PUT", "/api/exchanges/%2F/orders", `{"type":"fanout"}`, nil), 400)
	var ex map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/exchanges/%2F/orders", "", &ex), 200)
	if ex["durable"] != false || ex["type"] != "topic" {
		t.Fatalf("exchange = %v (durable defaults to false, as in RabbitMQ)", ex)
	}
	expectStatus(t, call(t, ts, "GET", "/api/exchanges/%2F/amq.default", "", &ex), 200)
	if ex["name"] != "" {
		t.Fatalf("amq.default = %v", ex)
	}

	expectStatus(t, call(t, ts, "PUT", "/api/queues/%2F/created", `{"durable":true}`, nil), 201)
	expectStatus(t, call(t, ts, "PUT", "/api/queues/%2F/bad", `{"durable":true,"arguments":{"x-max-length":"x"}}`, nil), 400)
	expectStatus(t, call(t, ts, "PUT", "/api/exchanges/%2F/untyped", `{}`, nil), 201)
	res := call(t, ts, "POST", "/api/bindings/%2F/e/orders/q/created", `{"routing_key":"order.*"}`, nil)
	expectStatus(t, res, 201)
	if loc := res.Header.Get("Location"); loc != "order.%2A" {
		t.Fatalf("Location = %q (properties keys are query-encoded, like RabbitMQ)", loc)
	}
	var bindings []map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/queues/%2F/created/bindings", "", &bindings), 200)
	if len(bindings) != 2 || bindings[0]["source"] != "" || bindings[1]["source"] != "orders" {
		t.Fatalf("queue bindings = %v (want the implicit default binding first)", bindings)
	}
	expectStatus(t, call(t, ts, "GET", "/api/exchanges/%2F/orders/bindings/source", "", &bindings), 200)
	if len(bindings) != 1 || bindings[0]["properties_key"] != "order.%2A" {
		t.Fatalf("source bindings = %v", bindings)
	}
	expectStatus(t, call(t, ts, "GET", "/api/bindings/%2F/e/orders/q/created/order.*", "", nil), 200)
	expectStatus(t, call(t, ts, "GET", "/api/bindings/%2F/e/orders/q/created/order.%252A", "", nil), 200)

	var routed map[string]any
	expectStatus(t, call(t, ts, "POST", "/api/exchanges/%2F/orders/publish",
		`{"routing_key":"order.new","payload":"hello","payload_encoding":"string","properties":{"content_type":"text/plain","delivery_mode":2,"headers":{"n":1}}}`, &routed), 200)
	if routed["routed"] != true {
		t.Fatalf("publish = %v", routed)
	}
	var msgs []map[string]any
	expectStatus(t, call(t, ts, "POST", "/api/queues/%2F/created/get", `{"count":5,"ackmode":"ack_requeue_true","encoding":"auto"}`, &msgs), 200)
	if len(msgs) != 1 || msgs[0]["payload"] != "hello" || msgs[0]["redelivered"] != false {
		t.Fatalf("get = %v", msgs)
	}
	props, _ := msgs[0]["properties"].(map[string]any)
	if props["content_type"] != "text/plain" || props["delivery_mode"] != float64(2) {
		t.Fatalf("properties = %v (want snake_case names)", props)
	}
	expectStatus(t, call(t, ts, "POST", "/api/queues/%2F/created/get", `{"count":1,"ackmode":"ack_requeue_false","encoding":"auto"}`, &msgs), 200)
	if len(msgs) != 1 || msgs[0]["redelivered"] != true {
		t.Fatalf("second get = %v (requeued messages are redelivered)", msgs)
	}

	expectStatus(t, call(t, ts, "DELETE", "/api/bindings/%2F/e/orders/q/created/order.*", "", nil), 204)
	expectStatus(t, call(t, ts, "POST", "/api/exchanges/%2F/orders/publish", `{"routing_key":"order.new","payload":"x","payload_encoding":"string","properties":{}}`, &routed), 200)
	if routed["routed"] != false {
		t.Fatalf("publish after unbind = %v", routed)
	}
	expectStatus(t, call(t, ts, "POST", "/api/exchanges/%2F/amq.default/publish", `{"routing_key":"created","payload":"direct","payload_encoding":"string","properties":{}}`, &routed), 200)
	if routed["routed"] != true {
		t.Fatalf("default exchange publish = %v", routed)
	}
	expectStatus(t, call(t, ts, "POST", "/api/bindings/%2F/e/amq.default/q/created", `{"routing_key":"x"}`, nil), 401)
	expectStatus(t, call(t, ts, "DELETE", "/api/queues/%2F/created/contents", "", nil), 204)
	expectStatus(t, call(t, ts, "DELETE", "/api/exchanges/%2F/orders", "", nil), 204)
	expectStatus(t, call(t, ts, "GET", "/api/exchanges/%2F/orders", "", nil), 404)
}

func TestListQueryParameters(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	v, _ := b.VHost("/")
	for _, name := range []string{"c", "a", "b", "other"} {
		if _, err := v.DeclareQueue(name, false, true, false, false, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	var page struct {
		Items         []map[string]any `json:"items"`
		FilteredCount int              `json:"filtered_count"`
		TotalCount    int              `json:"total_count"`
		PageCount     int              `json:"page_count"`
	}
	expectStatus(t, call(t, ts, "GET", "/api/queues?page=1&page_size=2&name=^[abc]$&use_regex=true&columns=name,vhost", "", &page), 200)
	if page.TotalCount != 4 || page.FilteredCount != 3 || page.PageCount != 2 || len(page.Items) != 2 {
		t.Fatalf("page = %+v", page)
	}
	if page.Items[0]["name"] != "a" || page.Items[1]["name"] != "b" || len(page.Items[0]) != 2 {
		t.Fatalf("items = %v", page.Items)
	}
	var list []map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/queues/%2F?sort=name&sort_reverse=true&columns=name", "", &list), 200)
	if len(list) != 4 || list[0]["name"] != "other" || list[3]["name"] != "a" {
		t.Fatalf("sorted = %v", list)
	}
	expectStatus(t, call(t, ts, "GET", "/api/queues?page=9", "", nil), 400)
	expectStatus(t, call(t, ts, "GET", "/api/queues/missing", "", nil), 404)
	expectStatus(t, call(t, ts, "PATCH", "/api/queues", "", nil), 405)
	expectStatus(t, call(t, ts, "GET", "/api/nope", "", nil), 404)
}

type fakeConn struct {
	closed chan string
}

func TestConnectionAndChannelEndpoints(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	fc := fakeConn{closed: make(chan string, 1)}
	b.RegisterConnection(broker.ConnectionInfo{
		Protocol: "AMQP 0-9-1", Remote: "10.0.0.5:40000", Local: "10.0.0.2:5672",
		User: "guest", VHost: "/", State: "running", Channels: 1,
		ClientProperties: map[string]any{"connection_name": "orders-api"},
		Close:            func(reason string) { fc.closed <- reason },
		ChannelInfo: func() []broker.ChannelInfo {
			return []broker.ChannelInfo{{Number: 1, Prefetch: 10, Consumers: 2, Confirm: true, State: "running"}}
		},
	})
	name := "10.0.0.5:40000 -> 10.0.0.2:5672"
	var conns []map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/connections", "", &conns), 200)
	if len(conns) != 1 || conns[0]["name"] != name || conns[0]["user_provided_name"] != "orders-api" || conns[0]["peer_port"] != float64(40000) {
		t.Fatalf("connections = %v", conns)
	}
	path := "/api/connections/" + url.PathEscape(name)
	expectStatus(t, call(t, ts, "GET", path, "", nil), 200)
	var chans []map[string]any
	expectStatus(t, call(t, ts, "GET", path+"/channels", "", &chans), 200)
	if len(chans) != 1 || chans[0]["name"] != name+" (1)" || chans[0]["prefetch_count"] != float64(10) || chans[0]["confirm"] != true {
		t.Fatalf("channels = %v", chans)
	}
	expectStatus(t, call(t, ts, "GET", "/api/channels/"+url.PathEscape(name+" (1)"), "", nil), 200)
	expectStatus(t, call(t, ts, "GET", "/api/vhosts/%2F/connections", "", &conns), 200)
	if len(conns) != 1 {
		t.Fatalf("vhost connections = %v", conns)
	}

	req, _ := http.NewRequest("DELETE", ts.URL+path, nil)
	req.SetBasicAuth("guest", "guest")
	req.Header.Set("X-Reason", "maintenance")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	expectStatus(t, res, 204)
	if reason := <-fc.closed; reason != "maintenance" {
		t.Fatalf("close reason = %q", reason)
	}
}

func TestHealthChecks(t *testing.T) {
	s, _ := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	for _, path := range []string{
		"/api/health/checks/alarms", "/api/health/checks/local-alarms", "/api/health/checks/virtual-hosts",
		"/api/health/checks/port-listener/5672", "/api/health/checks/protocol-listener/amqp",
		"/api/health/checks/protocol-listener/amqp091", "/api/health/checks/node-is-quorum-critical",
		"/api/health/checks/certificate-expiration/1/months", "/api/health/checks/ready-to-serve-clients",
		"/api/aliveness-test/%2F",
	} {
		var body map[string]any
		expectStatus(t, call(t, ts, "GET", path, "", &body), 200)
		if body["status"] != "ok" {
			t.Fatalf("%s = %v", path, body)
		}
	}
	var body map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/health/checks/port-listener/1", "", &body), 503)
	if body["status"] != "failed" {
		t.Fatalf("port-listener/1 = %v", body)
	}
	expectStatus(t, call(t, ts, "GET", "/api/health/checks/protocol-listener/amqp%2Fssl", "", nil), 503)
}

func TestClusterNameAndStubs(t *testing.T) {
	s, _ := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	expectStatus(t, call(t, ts, "PUT", "/api/cluster-name", `{"name":"prod"}`, nil), 204)
	var cn map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/cluster-name", "", &cn), 200)
	if cn["name"] != "prod" {
		t.Fatalf("cluster-name = %v", cn)
	}
	var ov map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/overview", "", &ov), 200)
	if ov["cluster_name"] != "prod" {
		t.Fatalf("overview cluster_name = %v", ov["cluster_name"])
	}
	for _, path := range []string{"/api/extensions", "/api/parameters", "/api/operator-policies", "/api/topic-permissions", "/api/vhost-limits", "/api/feature-flags", "/api/global-parameters"} {
		var list []any
		expectStatus(t, call(t, ts, "GET", path, "", &list), 200)
	}
	expectStatus(t, call(t, ts, "PUT", "/api/parameters/federation-upstream/%2F/up", `{"value":{}}`, nil), 400)
	expectStatus(t, call(t, ts, "GET", "/api/nodes/"+url.PathEscape(s.Config.NodeName), "", nil), 200)
	expectStatus(t, call(t, ts, "GET", "/api/nodes/rabbit@elsewhere", "", nil), 404)
	expectStatus(t, call(t, ts, "GET", "/api/definitions/%2F", "", nil), 200)
}

func TestManagementUsersSeeOnlyTheirVHosts(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	if err := b.DeclareVHost("private"); err != nil {
		t.Fatal(err)
	}
	pv, _ := b.VHost("private")
	if _, err := pv.DeclareQueue("secret", false, true, false, false, nil, ""); err != nil {
		t.Fatal(err)
	}
	perms := []auth.Permission{{VHost: "/", Configure: ".*", Write: ".*", Read: ".*"}}
	if err := b.Auth().Add("dev", "dev", []string{auth.TagManagement}, perms); err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest("GET", ts.URL+"/api/queues", nil)
	req.SetBasicAuth("dev", "dev")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != 200 || strings.Contains(string(data), "secret") {
		t.Fatalf("status=%d body=%s", res.StatusCode, data)
	}
	if res := requestAs(t, ts, "dev", "dev", "GET", "/api/queues/private/secret", ""); res.StatusCode != 401 {
		t.Fatalf("other vhost status = %d", res.StatusCode)
	}
	if res := requestAs(t, ts, "dev", "dev", "PUT", "/api/queues/%2F/mine", `{}`); res.StatusCode != 201 {
		t.Fatalf("own vhost declare status = %d", res.StatusCode)
	}
	if res := requestAs(t, ts, "dev", "dev", "PUT", "/api/vhosts/x", `{}`); res.StatusCode != 401 {
		t.Fatalf("vhost creation by non-admin status = %d", res.StatusCode)
	}
	if res := requestAs(t, ts, "dev", "dev", "GET", "/api/nodes", ""); res.StatusCode != 401 {
		t.Fatalf("nodes by management user status = %d", res.StatusCode)
	}
}

func TestAlarmsAreReported(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	b.Alarms().Set(broker.AlarmMemory, true)

	var body map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/health/checks/alarms", "", &body), 503)
	alarms, _ := body["alarms"].([]any)
	if body["status"] != "failed" || body["reason"] != "There are alarms in effect in the cluster" || len(alarms) != 1 {
		t.Fatalf("alarms check = %v", body)
	}
	if a, _ := alarms[0].(map[string]any); a["resource"] != "memory" || a["node"] != s.node() {
		t.Fatalf("alarm = %v", alarms[0])
	}
	expectStatus(t, call(t, ts, "GET", "/api/health/checks/local-alarms", "", &body), 503)
	if body["reason"] != "There are alarms in effect on the node" {
		t.Fatalf("local alarms check = %v", body)
	}
	var nodes []map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/nodes", "", &nodes), 200)
	if nodes[0]["mem_alarm"] != true || nodes[0]["disk_free_alarm"] != false {
		t.Fatalf("node alarms = %v %v", nodes[0]["mem_alarm"], nodes[0]["disk_free_alarm"])
	}
	expectLines(t, scrape(t, httptest.NewServer(s.PrometheusHandler()), "/metrics"),
		"rabbitmq_alarms_memory_used_watermark 1", "rabbitmq_alarms_free_disk_space_watermark 0")

	b.Alarms().Set(broker.AlarmMemory, false)
	expectStatus(t, call(t, ts, "GET", "/api/health/checks/alarms", "", nil), 200)
}

func TestCLIChangesAlarmLimits(t *testing.T) {
	s, b := setup(t)
	ts := httptest.NewServer(s.TrustedHandler())
	defer ts.Close()
	expectStatus(t, call(t, ts, "PUT", "/api/cli/alarm-limits", `{"memory_absolute": 1000, "disk_absolute": 2000}`, nil), 204)
	if mem, disk := b.Alarms().Limits(); mem != 1000 || disk != 2000 {
		t.Fatalf("limits = %d, %d", mem, disk)
	}
	// Not on the public listener.
	pub := httptest.NewServer(s.Handler())
	defer pub.Close()
	if res := call(t, pub, "PUT", "/api/cli/alarm-limits", `{"memory_absolute": 1}`, nil); res.StatusCode == 204 {
		t.Fatal("the public management API changed the alarm limits")
	}
}
