package auth

import (
	"errors"
	"reflect"
	"testing"

	"github.com/rroblf01/bunnymq/internal/ldap/ldaptest"
)

const base = "dc=example,dc=org"

func ldapDirectory() []ldaptest.Entry {
	person := func(uid string, attrs map[string][]string) ldaptest.Entry {
		a := map[string][]string{"objectClass": {"inetOrgPerson"}, "uid": {uid}, "userPassword": {uid}}
		for k, v := range attrs {
			a[k] = v
		}
		return ldaptest.Entry{DN: "uid=" + uid + ",ou=people," + base, Attrs: a}
	}
	entry := func(dn string, attrs map[string][]string) ldaptest.Entry {
		return ldaptest.Entry{DN: dn, Attrs: attrs}
	}
	return []ldaptest.Entry{
		entry(base, nil),
		entry("ou=people,"+base, nil),
		entry("ou=groups,"+base, nil),
		entry("ou=vhosts,"+base, nil),
		entry("ou=topics,"+base, nil),
		person("alice", map[string][]string{"employeeType": {"dev"}}),
		person("bob", map[string][]string{"employeeType": {"ops", "oncall"}}),
		person("carol", nil),
		entry("cn=admins,ou=groups,"+base, map[string][]string{"member": {"uid=alice,ou=people," + base}}),
		entry("cn=devs,ou=groups,"+base, map[string][]string{"member": {"cn=admins,ou=groups," + base, "uid=carol,ou=people," + base}}),
		entry("cn=dev,ou=vhosts,"+base, nil),
		entry("cn=bob.allowed,ou=topics,"+base, nil),
	}
}

// newTestLDAP returns a backend configured as test/compat/differential/ldap.
func newTestLDAP(t *testing.T) (*LDAPBackend, *ldaptest.Server) {
	t.Helper()
	srv, err := ldaptest.Start(ldapDirectory())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	l := NewLDAPBackend()
	l.Servers, l.Port = []string{"127.0.0.1"}, srv.Port()
	l.UserDNPattern = "uid=${username},ou=people," + base
	l.GroupLookupBase = "ou=groups," + base
	must := func(s string) any {
		q, err := ParseLDAPQuery(s)
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	l.TagQueries, err = ParseLDAPTagQueries(`[{administrator, {in_group, "cn=admins,ou=groups,dc=example,dc=org"}},
		{management, {in_group_nested, "cn=devs,ou=groups,dc=example,dc=org"}},
		{monitoring, {equals, {attribute, "${user_dn}", "employeeType"}, "ops"}}]`)
	if err != nil {
		t.Fatal(err)
	}
	l.VHostQuery = must(`{'or', [{equals, "${vhost}", "/"}, {exists, "cn=${vhost},ou=vhosts,dc=example,dc=org"}]}`)
	l.ResourceQuery = must(`{for, [{permission, configure, {in_group, "cn=admins,ou=groups,dc=example,dc=org"}},
		{permission, write, {'or', [{match, {string, "${name}"}, {string, "^${username}-"}}, {equals, "${name}", "amq.topic"}]}},
		{permission, read, {'not', {equals, "${name}", "secret"}}}]}`)
	l.TopicQuery = must(`{'not', {exists, "cn=${routing_key},ou=topics,dc=example,dc=org"}}`)
	return l, srv
}

func ldapLogin(t *testing.T, l *LDAPBackend, user string) *Identity {
	t.Helper()
	name, tags, st, err := l.Login(LoginRequest{Username: user, Password: user})
	if err != nil {
		t.Fatalf("login %s: %v", user, err)
	}
	return &Identity{Name: name, Tags: tags, State: st}
}

func TestLDAPLogin(t *testing.T) {
	l, _ := newTestLDAP(t)
	for user, want := range map[string][]string{
		"alice": {"administrator", "management"},
		"bob":   {"monitoring"},
		"carol": {"management"},
	} {
		if id := ldapLogin(t, l, user); !reflect.DeepEqual(id.Tags, want) {
			t.Errorf("%s tags = %v, want %v", user, id.Tags, want)
		}
	}
	for _, c := range [][2]string{{"alice", "wrong"}, {"nobody", "x"}, {"alice", ""}, {"a,b", "x"}} {
		if _, _, _, err := l.Login(LoginRequest{Username: c[0], Password: c[1]}); err != ErrRefused {
			t.Errorf("login %v: %v, want refused", c, err)
		}
	}
}

func TestLDAPAuthorization(t *testing.T) {
	l, _ := newTestLDAP(t)
	alice, bob := ldapLogin(t, l, "alice"), ldapLogin(t, l, "bob")

	check := func(what string, ok bool, err error, wantOK bool, wantErr error) {
		t.Helper()
		if ok != wantOK || !errors.Is(err, wantErr) {
			t.Errorf("%s = %v, %v; want %v, %v", what, ok, err, wantOK, wantErr)
		}
	}
	ok, err := l.VHost(bob, "/", "", nil)
	check("vhost /", ok, err, true, nil)
	ok, err = l.VHost(bob, "dev", "", nil)
	check("vhost dev", ok, err, true, nil)
	// A failed search ends the 'or': an evaluation error, not a refusal.
	ok, err = l.VHost(bob, "other", "", nil)
	check("vhost other", ok, err, false, errEvaluate)

	ok, err = l.Resource(alice, "/", "queue", "q", "configure")
	check("alice configure", ok, err, true, nil)
	ok, err = l.Resource(bob, "/", "queue", "q", "configure")
	check("bob configure", ok, err, false, nil)
	ok, err = l.Resource(bob, "/", "queue", "bob-q", "write")
	check("bob write own", ok, err, true, nil)
	ok, err = l.Resource(bob, "/", "exchange", "amq.topic", "write")
	check("bob write amq.topic", ok, err, true, nil)
	ok, err = l.Resource(bob, "/", "exchange", "amq.default", "write")
	check("bob write default", ok, err, false, nil)
	ok, err = l.Resource(bob, "/", "queue", "secret", "read")
	check("bob read secret", ok, err, false, nil)
	ok, err = l.Resource(bob, "/", "queue", "q", "read")
	check("bob read", ok, err, true, nil)

	ok, err = l.Topic(bob, "/", "amq.topic", "write", "bob.allowed", nil)
	check("topic allowed", ok, err, false, nil)
	// 'not' of a failed search crashes RabbitMQ's evaluator.
	ok, err = l.Topic(bob, "/", "amq.topic", "write", "bob.other", nil)
	check("topic other", ok, err, false, ErrBackendCrash)
}

func TestLDAPReconnects(t *testing.T) {
	l, srv := newTestLDAP(t)
	bob := ldapLogin(t, l, "bob")
	srv.DropConnections()
	if ok, err := l.VHost(bob, "dev", "", nil); !ok || err != nil {
		t.Fatalf("after a dropped connection: %v, %v", ok, err)
	}
}

func TestLDAPUnreachable(t *testing.T) {
	l, srv := newTestLDAP(t)
	srv.Close()
	if _, _, _, err := l.Login(LoginRequest{Username: "bob", Password: "bob"}); err != errConnect {
		t.Fatalf("login with no server: %v, want %v", err, errConnect)
	}
}

func TestParseLDAPQuery(t *testing.T) {
	for _, q := range []string{
		`{constant, true}`, `{in_group, "cn=x"}`, `{in_group_nested, "cn=x", "member"}`,
		`{for, []}`, `{'and', []}`, `{'or', []}`, `{'not', {constant, true}}`,
		`{equals, "a", "b"}`, `{match, "a", "b"}`, `[]`,
	} {
		if _, err := ParseLDAPQuery(q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	// RabbitMQ refuses these at the top level (they are fine nested).
	for _, q := range []string{
		`{exists, "cn=x"}`, `{constant, maybe}`, `{in_group, "cn=x", "member"}`,
		`{in_group_nested, "cn=x"}`, `{'and', {constant, true}}`, `{string, "x"}`, `{`,
	} {
		if _, err := ParseLDAPQuery(q); err == nil {
			t.Errorf("%s: accepted", q)
		}
	}
}

func TestLDAPAndOrLastResult(t *testing.T) {
	l, _ := newTestLDAP(t)
	bob := ldapLogin(t, l, "bob")
	for q, want := range map[string]error{
		// 'or' stops at true, before the failing search.
		`{'or', [{constant, true}, {exists, "cn=missing,dc=example,dc=org"}]}`: nil,
		// 'and' stops at false.
		`{'and', [{constant, false}, {exists, "cn=missing,dc=example,dc=org"}]}`: nil,
		// The failing search is the last result.
		`{'and', [{constant, true}, {exists, "cn=missing,dc=example,dc=org"}]}`: errEvaluate,
	} {
		t.Run(q, func(t *testing.T) {
			parsed, err := ParseLDAPQuery(q)
			if err != nil {
				t.Fatal(err)
			}
			l.VHostQuery = parsed
			if _, err := l.VHost(bob, "x", "", nil); !errors.Is(err, want) {
				t.Fatalf("err = %v, want %v", err, want)
			}
		})
	}
}
