package erlterm

import (
	"reflect"
	"testing"
)

func TestParse(t *testing.T) {
	for src, want := range map[string]Term{
		`{constant, true}`:              Tuple{Atom("constant"), Atom("true")},
		`{in_group, "cn=a,ou=g"}.`:      Tuple{Atom("in_group"), String("cn=a,ou=g")},
		`[{administrator, {'not', x}}]`: List{Tuple{Atom("administrator"), Tuple{Atom("not"), Atom("x")}}},
		`<<"/">>`:                       Binary("/"),
		`<<1,2>>`:                       Binary("\x01\x02"),
		`-12`:                           Int(-12),
		`16#ff`:                         Int(255),
		`1.5`:                           Float(1.5),
		`$a`:                            Int('a'),
		`"a\"b\n"`:                      String("a\"b\n"),
		`#{a => 1}`:                     Map{{Atom("a"), Int(1)}},
		`[]`:                            List{},
		"% comment\n{a} % trailing":     Tuple{Atom("a")},
		`'quoted atom'`:                 Atom("quoted atom"),
	} {
		got, err := Parse(src)
		if err != nil {
			t.Errorf("%s: %v", src, err)
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %#v, want %#v", src, got, want)
		}
	}
	for _, bad := range []string{`{a`, `[a,]`, `"x`, `{a} b`, `<<300>>`} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("%s: accepted", bad)
		}
	}
}

func TestEqual(t *testing.T) {
	if !Equal(String("ab"), List{Int('a'), Int('b')}) || Equal(String("ab"), Binary("ab")) || !Equal(Atom("x"), Atom("x")) {
		t.Fatal("Equal")
	}
}
