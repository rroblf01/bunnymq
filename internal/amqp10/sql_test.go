package amqp10

import "testing"

func TestSQLParse(t *testing.T) {
	valid := []string{
		"k = 1", "k = 1 AND s LIKE 'r%'", "NOT k = 1", "p.subject = 'x'", "properties.message_id = 'm'",
		"h.priority > 3", "[weird key] = 'v'", "a.k IN (1, 2, 3)", "k NOT IN (1)", "k IS NULL", "k IS NOT NULL",
		"s NOT LIKE 'a\\_%' ESCAPE '\\'", "k + 1 * 2 - 3 / 4 % 5 = 0", "-k = -1", "UTC() > 0", "(k = 1) = TRUE",
		"k <> 1", "k != 1", "0x0A = k", "1.5E3 = k", "'it''s' = s", "\"q\"\"q\" = s",
	}
	for _, s := range valid {
		if _, err := parseSQL(s); err != nil {
			t.Errorf("%q: %v", s, err)
		}
	}
	invalid := []string{
		"", "k = ", "k = 1 = 2", "and = 1", "true = k", "k IS NULL AND", "(k) IS NULL", "k + 1 IS NULL",
		"x.subject = 1", "p.nope = 1", "k LIKE s", "k LIKE 'a' ESCAPE 'ab'", "k LIKE 'a\\' ESCAPE '\\'",
		"- - 1 = 1", "UTC = 1", "k = 1.", "k ? 1", "lower = 1",
	}
	for _, s := range invalid {
		if _, err := parseSQL(s); err == nil {
			t.Errorf("%q parsed", s)
		}
	}
}

func TestSQLEval(t *testing.T) {
	m := &sqlMessage{
		props: []any{"m-1", nil, nil, "order.created"},
		app:   map[string]any{"k": int32(1), "f": 2.0, "s": "red-apple", "b": true},
	}
	cases := map[string]any{
		"k = 1":                       true,
		"k = 1.0":                     true,
		"f = 2":                       true,
		"k = '1'":                     false,
		"k > 'a'":                     false,
		"missing = 1":                 nil,
		"missing = 1 OR k = 1":        true,
		"missing = 1 AND k = 2":       false,
		"NOT missing = 1":             nil,
		"s LIKE 'red%'":               true,
		"s LIKE '%apple'":             true,
		"s LIKE 'r_d-%e'":             true,
		"s LIKE 'red'":                false,
		"k LIKE 'x'":                  nil,
		"k IN (3, 1.0)":               true,
		"missing IN (1)":              nil,
		"missing IS NULL":             true,
		"p.subject = 'order.created'": true,
		"p.message_id LIKE 'm-%'":     true,
		"h.priority = 4":              true,
		"7 / 2 = 3.5":                 true,
		"7 % 2 = 1":                   true,
		"1 / 0 = 1":                   nil,
		"b = TRUE":                    true,
		"b":                           true,
		"s > 'red'":                   true,
		"0x6D2D31 = p.message_id":     true,
	}
	for src, want := range cases {
		n, err := parseSQL(src)
		if err != nil {
			t.Errorf("%q: %v", src, err)
			continue
		}
		if got := n.eval(m); got != want {
			t.Errorf("%q = %v, want %v", src, got, want)
		}
	}
}
