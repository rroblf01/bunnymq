package mqtt

import (
	"encoding/json"
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Subscription options survive the binding arguments, also after a restart
// has decoded them from JSON.
func TestSubOptionsBindingArgs(t *testing.T) {
	cases := []subOptions{
		{id: 7, hasID: true, qos: 1, noLocal: true, retainAsPublished: true, retainHandling: 2},
		{id: 0, hasID: true},
		{qos: 1},
	}
	for _, o := range cases {
		args := o.bindingArgs("a.b")
		if got := parseSubOptions(args); got != o {
			t.Errorf("table: got %+v, want %+v", got, o)
		}
		raw, _ := json.Marshal(args)
		var restored map[string]any
		_ = json.Unmarshal(raw, &restored)
		if got := parseSubOptions(model.Table(restored)); got != o {
			t.Errorf("json: got %+v, want %+v", got, o)
		}
	}
	if args := (subOptions{qos: 1, v311: true}).bindingArgs("a"); args != nil {
		t.Errorf("MQTT 3.1.1 bindings have no arguments: %v", args)
	}
	if got := parseSubOptions(nil); !got.v311 {
		t.Errorf("no arguments read as MQTT 3.1.1: %+v", got)
	}
}
