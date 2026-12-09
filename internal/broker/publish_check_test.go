package broker

import "testing"

func TestCheckPublishProperties(t *testing.T) {
	cases := []struct {
		userID, exp string
		hasExp      bool
		want        string
	}{
		{"", "60000", true, ""},
		{"guest", "+5", true, ""},
		{"bob", "", false, "user_id property set to 'bob' but authenticated user was 'guest'"},
		{"", "abc", true, "invalid expiration 'abc': no_integer"},
		{"", "", true, "invalid expiration '': no_integer"},
		{"", " 10", true, "invalid expiration ' 10': no_integer"},
		{"", "-1", true, "invalid expiration '-1': {value_negative,-1}"},
		{"", "1.5", true, "invalid expiration '1.5': {leftover_string,\".5\"}"},
		{"", "4294967295", true, ""},
		{"", "99999999999999999999", true, "invalid expiration '99999999999999999999': {value_too_large,\n                                            99999999999999999999}"},
	}
	for _, c := range cases {
		err := CheckPublishProperties(c.userID, "guest", false, c.exp, c.hasExp)
		got := ""
		if err != nil {
			got = err.Text
		}
		if got != c.want {
			t.Errorf("%q/%q: got %q, want %q", c.userID, c.exp, got, c.want)
		}
	}
	if CheckPublishProperties("bob", "guest", true, "", false) != nil {
		t.Error("an impersonator may set another user-id")
	}
}
