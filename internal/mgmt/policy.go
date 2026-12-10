package mgmt

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/rroblf01/bunnymq/internal/model"
)

// operatorPolicyKeys are the keys an operator policy may set, as in RabbitMQ.
var operatorPolicyKeys = map[string]bool{
	"expires": true, "message-ttl": true, "max-length": true, "max-length-bytes": true,
	"max-in-memory-length": true, "max-in-memory-bytes": true, "delivery-limit": true,
	"overflow": true, "queue-version": true, "target-group-size": true,
}

var validApplyTo = map[string]bool{
	"queues": true, "classic_queues": true, "quorum_queues": true, "streams": true, "exchanges": true, "all": true,
}

// policyValueChecks validate the values of the keys both kinds of policy
// share, with RabbitMQ's descriptions.
var policyValueChecks = map[string]struct {
	ok   func(any) bool
	what string
}{
	"expires":              {func(v any) bool { n, ok := policyInt(v); return ok && n > 0 }, "queue expiry"},
	"message-ttl":          {nonNegative, "message TTL"},
	"max-length":           {nonNegative, "maximum length"},
	"max-length-bytes":     {nonNegative, "maximum length in bytes"},
	"max-in-memory-length": {nonNegative, "maximum memory in bytes"},
	"max-in-memory-bytes":  {nonNegative, "maximum memory in bytes"},
	"delivery-limit":       {func(v any) bool { _, ok := policyInt(v); return ok }, "delivery limit"},
	"overflow": {func(v any) bool {
		s, _ := v.(string)
		return s == "drop-head" || s == "reject-publish" || s == "reject-publish-dlx"
	}, "overflow value"},
	"queue-version":     {func(v any) bool { n, ok := policyInt(v); return ok && (n == 1 || n == 2) }, "queue-version value"},
	"target-group-size": {func(v any) bool { n, ok := policyInt(v); return ok && n > 0 }, "qq target count value"},
}

// policyInt reads a JSON integer.
func policyInt(v any) (int64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := n.Int64()
	return i, err == nil
}

func nonNegative(v any) bool {
	n, ok := policyInt(v)
	return ok && n >= 0
}

// validatePolicy checks a policy like RabbitMQ and returns the reason of a
// refusal (without RabbitMQ's "Validation failed" prefix), or "".
func validatePolicy(pattern, applyTo string, def model.Table, operator bool) string {
	if _, err := regexp.Compile(pattern); err != nil {
		msg := err.Error()
		if i := strings.LastIndex(msg, ": "); i >= 0 {
			msg = msg[:i]
		}
		return fmt.Sprintf("pattern should be regular expression but is invalid: %s", msg)
	}
	if applyTo != "" && !validApplyTo[applyTo] {
		return fmt.Sprintf("apply-to '%s' unrecognised; should be one of: 'queues', 'classic_queues', "+
			" 'quorum_queues', 'streams', 'exchanges', or 'all'", applyTo)
	}
	if len(def) == 0 {
		return "no policy provided"
	}
	keys := make([]string, 0, len(def))
	for k := range def {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if operator {
		var unknown []string
		for _, k := range keys {
			if !operatorPolicyKeys[k] {
				unknown = append(unknown, fmt.Sprintf("{<<\"%s\">>,%s}", k, erlTerm(def[k])))
			}
		}
		if len(unknown) > 0 {
			return "[" + strings.Join(unknown, ",") + "] are not recognised policy settings"
		}
	}
	for _, k := range keys {
		if c, ok := policyValueChecks[k]; ok && !c.ok(def[k]) {
			return fmt.Sprintf("%s is not a valid %s", erlTerm(def[k]), c.what)
		}
	}
	return ""
}
