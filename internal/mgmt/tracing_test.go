package mgmt

import (
	"strings"
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

// The expected text is what RabbitMQ 4.3's tracer wrote for these
// properties.
func TestTracePropertiesPrettyPrint(t *testing.T) {
	props := model.Table{
		"app_id": "app", "message_id": "m-2", "correlation_id": strings.Repeat("c", 30),
		"headers": model.Table{
			"long": strings.Repeat("z", 70), "n": int32(3),
			"nested": model.Table{"a": []any{int32(1), "x", model.Table{"deep": strings.Repeat("y", 40)}}, "b": true},
		},
	}
	want := `[{<<"app_id">>,longstr,<<"app">>},
               {<<"message_id">>,longstr,<<"m-2">>},
               {<<"correlation_id">>,longstr,
                <<"cccccccccccccccccccccccccccccc">>},
               {<<"headers">>,table,
                [{<<"long">>,longstr,
                  <<"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz">>},
                 {<<"n">>,signedint,3},
                 {<<"nested">>,table,
                  [{<<"a">>,array,
                    [{signedint,1},
                     {longstr,<<"x">>},
                     {table,[{<<"deep">>,longstr,
                              <<"yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy">>}]}]},
                   {<<"b">>,bool,true}]}]}]`
	if got := pretty(tableTerm(props, tracePropertyOrder), 14, 0); got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestSafeTraceName(t *testing.T) {
	for name, ok := range map[string]bool{"t": true, "a/b": true, "../x": false, "/abs": false, "a/../b": false, "": false} {
		if safeTraceName(name) != ok {
			t.Errorf("safeTraceName(%q) = %v", name, !ok)
		}
	}
}
