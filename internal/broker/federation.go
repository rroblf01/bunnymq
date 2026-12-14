package broker

import "github.com/rroblf01/bunnymq/internal/model"

// FederationUpstreamType is the exchange type the federation plugin declares
// on an upstream: a fanout that drops messages which already went through
// the downstream, or through too many hops (rabbit_federation_upstream_exchange).
const FederationUpstreamType = "x-federation-upstream"

// The x-federation-upstream exchange's arguments.
const (
	federationMaxHopsArg   = "x-max-hops"
	federationDownNameArg  = "x-downstream-name"
	federationDownVHostArg = "x-downstream-vhost"
)

func validateFederationUpstreamArgs(args model.Table) *Error {
	v, ok := args[federationMaxHopsArg]
	if !ok {
		return errf(CodePreconditionFail, "Argument %s missing", federationMaxHopsArg)
	}
	if _, isLong := v.(int64); !isLong {
		return errf(CodePreconditionFail, "Argument %s must be of type long", federationMaxHopsArg)
	}
	return nil
}

// FederationShouldForward reports whether a message whose headers are h may
// go to a downstream named name (its cluster name) and vhost: the
// x-received-from array must be shorter than maxHops and not name them.
func FederationShouldForward(h model.Table, maxHops int64, name, vhost string) bool {
	seen, ok := h["x-received-from"].([]any)
	if !ok {
		return true
	}
	return int64(len(seen)) < maxHops && !FederationAlreadySeen(name, vhost, seen)
}

// FederationAlreadySeen reports whether an x-received-from or x-bound-from
// array has an entry for a cluster name and vhost.
func FederationAlreadySeen(name, vhost string, seen []any) bool {
	for _, e := range seen {
		var t model.Table
		switch x := e.(type) {
		case model.Table:
			t = x
		case map[string]any:
			t = x
		default:
			continue
		}
		if s, _ := stringValue(t["cluster-name"]); s != name {
			continue
		}
		if s, _ := stringValue(t["vhost"]); s == vhost {
			return true
		}
	}
	return false
}

func (e *Exchange) federationForwards(h model.Table) bool {
	maxHops, _ := e.Args[federationMaxHopsArg].(int64)
	name, _ := stringValue(e.Args[federationDownNameArg])
	vhost, _ := stringValue(e.Args[federationDownVHostArg])
	if name == "" {
		name = "unknown"
	}
	if vhost == "" {
		vhost = "unknown"
	}
	return FederationShouldForward(h, maxHops, name, vhost)
}
