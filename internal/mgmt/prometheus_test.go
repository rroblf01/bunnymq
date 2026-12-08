package mgmt

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

func scrape(t *testing.T, ts *httptest.Server, path string) string {
	t.Helper()
	res, err := http.Get(ts.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("%s: status %d", path, res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("%s: content type %q", path, ct)
	}
	return string(body)
}

func expectLines(t *testing.T, body string, lines ...string) {
	t.Helper()
	for _, line := range lines {
		if !strings.Contains(body, "\n"+line+"\n") {
			t.Errorf("missing line %q", line)
		}
	}
}

func TestPrometheusMetrics(t *testing.T) {
	s, b := setup(t)
	s.Config.ClusterName = ""
	v, _ := b.VHost("/")
	for _, q := range []string{"orders", "audit"} {
		if _, err := v.DeclareQueue(q, false, true, false, false, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		if _, err := v.Publish("", "orders", &model.Message{Body: []byte("12345")}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := v.Publish("", "nowhere", &model.Message{Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s.PrometheusHandler())
	defer ts.Close()

	agg := scrape(t, ts, "/metrics")
	expectLines(t, agg,
		"rabbitmq_queues 2",
		"rabbitmq_queue_messages_ready 3",
		"rabbitmq_queue_messages_ready_bytes 15",
		"rabbitmq_global_messages_received_total 4",
		"rabbitmq_global_messages_routed_total 3",
		"rabbitmq_global_messages_unroutable_dropped_total 1",
		"rabbitmq_queues_created_total 2",
		"# TYPE rabbitmq_queue_messages_ready gauge",
	)
	if !strings.Contains(agg, `rabbitmq_identity_info{rabbitmq_node="`+s.Config.NodeName+`"`) {
		t.Errorf("identity info missing: %s", agg)
	}
	if strings.Contains(agg, `queue="orders"`) {
		t.Error("aggregated metrics must not be labelled per queue")
	}

	per := scrape(t, ts, "/metrics/per-object")
	expectLines(t, per,
		`rabbitmq_queue_messages_ready{vhost="/",queue="orders"} 3`,
		`rabbitmq_queue_messages_ready{vhost="/",queue="audit"} 0`,
	)

	detailed := scrape(t, ts, "/metrics/detailed?family=queue_coarse_metrics&vhost=/")
	expectLines(t, detailed, `rabbitmq_detailed_queue_messages{vhost="/",queue="orders"} 3`)
	if strings.Contains(detailed, "rabbitmq_detailed_queue_consumers") {
		t.Error("detailed metrics returned a family that was not requested")
	}

	s.Config.PrometheusPerObject = true
	expectLines(t, scrape(t, ts, "/metrics"), `rabbitmq_queue_messages_ready{vhost="/",queue="orders"} 3`)
}
