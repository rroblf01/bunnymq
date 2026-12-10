package model

import "encoding/json"

// FromJSON restores a value decoded with json.Decoder.UseNumber into the
// types the broker uses for AMQP tables: whole numbers become int64, other
// numbers float64 and objects Table. Without this, integers read back from
// JSON would be float64, and a client redeclaring a queue with the same
// integer argument after a restart would get an inequivalent-argument error.
func FromJSON(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		f, _ := x.Float64()
		return f
	case map[string]any:
		return TableFromJSON(Table(x))
	case Table:
		return TableFromJSON(x)
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = FromJSON(x[i])
		}
		return out
	}
	return v
}

// TableFromJSON applies FromJSON to every value of a table.
func TableFromJSON(t Table) Table {
	if t == nil {
		return nil
	}
	out := make(Table, len(t))
	for k, v := range t {
		out[k] = FromJSON(v)
	}
	return out
}
