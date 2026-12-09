package broker

import (
	"fmt"
	"math/big"
	"strings"
)

// maxExpiry is RabbitMQ's ?MAX_EXPIRY_TIMER, the largest accepted
// per-message TTL in milliseconds.
const maxExpiry = 4294967295

// CheckPublishProperties validates the user-id and expiration properties
// of a published message as RabbitMQ does: user-id must name the
// authenticated user unless impersonator is set, and expiration must be a
// whole number of milliseconds within range. It returns the 406 error.
func CheckPublishProperties(userID, user string, impersonator bool, expiration string, hasExpiration bool) *Error {
	if userID != "" && userID != user && !impersonator {
		return errf(CodePreconditionFail, "user_id property set to '%s' but authenticated user was '%s'", userID, user)
	}
	if hasExpiration {
		if reason := expirationError(expiration); reason != "" {
			// The reason is printed with ~p after this prefix.
			prefix := fmt.Sprintf("invalid expiration '%s': ", expiration)
			return errf(CodePreconditionFail, "%s%s", prefix, wrapTerm(reason, len(prefix)))
		}
	}
	return nil
}

// expirationError mirrors rabbit_basic:parse_expiration, which reads the
// value with string:to_integer; it returns "" for a valid expiration.
func expirationError(s string) string {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	j := i
	for j < len(s) && s[j] >= '0' && s[j] <= '9' {
		j++
	}
	if j == i {
		return "no_integer"
	}
	if j < len(s) {
		return "{leftover_string,\"" + s[j:] + "\"}"
	}
	n, _ := new(big.Int).SetString(s[:j], 10)
	switch {
	case n.Sign() < 0:
		return "{value_negative," + n.String() + "}"
	case n.Cmp(big.NewInt(maxExpiry)) > 0:
		return "{value_too_large," + n.String() + "}"
	}
	return ""
}

// wrapTerm lays out a two-element tuple as io_lib's ~p does at column col
// with a line width of 80: when it does not fit, the second element goes on
// its own line, indented under the first.
func wrapTerm(term string, col int) string {
	if col+len(term) <= 80 || !strings.HasPrefix(term, "{") {
		return term
	}
	comma := strings.IndexByte(term, ',')
	if comma < 0 {
		return term
	}
	return term[:comma+1] + "\n" + strings.Repeat(" ", col+1) + term[comma+1:]
}
