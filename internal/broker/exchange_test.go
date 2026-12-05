package broker

import "testing"

func TestTopicPatterns(t *testing.T) {
	cases := []struct {
		p, k string
		want bool
	}{
		{"test.#", "test.a", true},
		{"stock.*.nyse", "stock.ibm.nyse", true},
		{"#", "", true},
		{"a.#", "a", true},
		{"a.*", "a.b", true},
		{"a.*", "a.b.c", false},
	}
	for _, c := range cases {
		if got := topicMatch(c.p, c.k); got != c.want {
			t.Errorf("topicMatch(%q,%q)=%v want %v", c.p, c.k, got, c.want)
		}
	}
}
