package mgmt

import (
	"net/http/httptest"
	"testing"
)

func TestHistorySamples(t *testing.T) {
	s := &Server{}
	h := &s.history
	h.series = map[string]*series{}
	// A counter that rises by 10 every 5 seconds from t=1000 to t=1060.
	for t := int64(1000); t <= 1060; t += 5 {
		h.record("q/v/q/publish", basicPolicy, t, uint64(t-1000)*2)
	}
	d := map[string]any{"rate": 2.0}
	s.addSamples(d, "q/v/q/publish", retention{60, 5}, 1062)
	samples := d["samples"].([]map[string]any)
	if len(samples) != 13 {
		t.Fatalf("%d samples, want 13", len(samples))
	}
	if samples[0]["timestamp"] != int64(1060000) || samples[0]["sample"] != uint64(120) {
		t.Fatalf("newest sample = %v", samples[0])
	}
	if samples[12]["timestamp"] != int64(1000000) || samples[12]["sample"] != uint64(0) {
		t.Fatalf("oldest sample = %v", samples[12])
	}
	if d["avg_rate"] != 2.0 || d["avg"] != 60.0 {
		t.Fatalf("avg = %v, avg_rate = %v", d["avg"], d["avg_rate"])
	}

	// Before the series began, samples are 0.
	d = map[string]any{}
	s.addSamples(d, "q/v/q/publish", retention{20, 10}, 1010)
	if got := d["samples"].([]map[string]any)[2]["sample"]; got != uint64(0) {
		t.Fatalf("sample before the first point = %v", got)
	}
}

func TestHistoryPrune(t *testing.T) {
	h := &history{series: map[string]*series{}}
	// A value that changes on every sample for two hours.
	for t := int64(0); t <= 7200; t += 5 {
		h.record("q", basicPolicy, t, uint64(t))
	}
	h.record("gone", basicPolicy, 0, 1)
	h.prune(7200)
	if _, ok := h.series["gone"]; ok {
		t.Fatal("the series of a gone object was kept")
	}
	pts := h.series["q"].pts
	// One point before the hour window, one a minute for the older part of
	// it and one every 5 seconds for the last 605 seconds.
	if n := len(pts); n < 60 || n > 190 {
		t.Fatalf("%d points kept", n)
	}
	if pts[0].t > 7200-3600 {
		t.Fatalf("the oldest point (%d) does not cover the window", pts[0].t)
	}
	ser := h.series["q"]
	for _, at := range []int64{7200, 7000, 6600} {
		if v := ser.at(at); v != uint64(at) {
			t.Fatalf("value at %d = %d", at, v)
		}
	}
}

func TestDetailsCarrySamplesOnRequest(t *testing.T) {
	s, _ := setup(t)
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	var plain map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/overview", "", &plain), 200)
	qt := plain["queue_totals"].(map[string]any)
	d := qt["messages_details"].(map[string]any)
	if len(d) != 1 || d["rate"] == nil {
		t.Fatalf("messages_details = %v", d)
	}
	var hist map[string]any
	expectStatus(t, call(t, ts, "GET", "/api/overview?lengths_age=60&lengths_incr=5&msg_rates_age=60&msg_rates_incr=5", "", &hist), 200)
	d = hist["queue_totals"].(map[string]any)["messages_details"].(map[string]any)
	if samples, _ := d["samples"].([]any); len(samples) != 13 || d["avg"] == nil || d["avg_rate"] == nil {
		t.Fatalf("messages_details = %v", d)
	}
	if _, ok := plain["message_stats"].(map[string]any)["publish_details"].(map[string]any)[seriesKey]; ok {
		t.Fatal("the series key leaked into the response")
	}
}
