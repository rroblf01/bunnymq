package broker

import (
	"fmt"
	"math"
	"reflect"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Redeclaring an existing exchange or queue succeeds only when the
// declaration is equivalent, judged the way RabbitMQ does: a fixed set of
// fields and arguments is compared and anything else is ignored, so clients
// that add arguments RabbitMQ does not check keep working.

// exchangeEquivalentArgs are the exchange arguments RabbitMQ compares.
var exchangeEquivalentArgs = []string{"alternate-exchange"}

// queueEquivalentArgs are the arguments RabbitMQ 4 compares for classic
// queues, in the order it checks them. x-delivery-limit and unknown arguments
// are ignored.
var queueEquivalentArgs = []string{
	"x-expires", "x-message-ttl", "x-dead-letter-exchange", "x-dead-letter-routing-key",
	"x-max-length", "x-max-length-bytes", "x-max-priority", "x-overflow", "x-queue-mode",
	"x-queue-version", "x-single-active-consumer", "x-queue-type",
	"x-queue-master-locator", "x-queue-leader-locator",
}

func (v *VHost) resourceName(kind, name string) string {
	return fmt.Sprintf("%s '%s' in vhost '%s'", kind, name, v.Name)
}

func inequivalent(resource, field, received, current string) *Error {
	return errf(CodePreconditionFail, "inequivalent arg '%s' for %s: received %s but current is %s",
		field, resource, received, current)
}

func assertField[T comparable](resource, field string, current, received T) *Error {
	if current == received {
		return nil
	}
	return inequivalent(resource, field, fmt.Sprintf("'%v'", received), fmt.Sprintf("'%v'", current))
}

// assertArgs compares the listed keys of two argument tables.
func assertArgs(resource string, current, received model.Table, keys []string) *Error {
	for _, k := range keys {
		cv, cok := current[k]
		rv, rok := received[k]
		switch {
		case !cok && !rok:
			continue
		case !cok:
			return inequivalent(resource, k, describeArg(rv), "none")
		case !rok:
			return inequivalent(resource, k, "none", describeArg(cv))
		case !sameArg(cv, rv):
			return inequivalent(resource, k, "'"+argString(rv)+"'", "'"+argString(cv)+"'")
		}
	}
	return nil
}

func describeArg(v any) string {
	return fmt.Sprintf("the value '%s' of type '%s'", argString(v), fieldType(v))
}

func argString(v any) string {
	switch x := v.(type) {
	case []byte:
		return string(x)
	case nil:
		return "undefined"
	}
	return fmt.Sprint(v)
}

// typeClass groups AMQP field types the way RabbitMQ compares them: integers
// of any width are one class, floating point another.
func typeClass(v any) string {
	switch t := fieldType(v); t {
	case "byte", "short", "signedint", "long":
		return "int"
	case "float", "double":
		return "float"
	default:
		return t
	}
}

func sameArg(a, b any) bool {
	if typeClass(a) != typeClass(b) {
		return false
	}
	switch typeClass(a) {
	case "int":
		x, _ := wholeNumber(a)
		y, _ := wholeNumber(b)
		return x == y
	case "float":
		return toFloat(a) == toFloat(b)
	case "longstr":
		return argString(a) == argString(b)
	}
	return reflect.DeepEqual(a, b)
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case float32:
		return float64(x)
	case float64:
		return x
	}
	return math.NaN()
}

func (v *VHost) assertExchangeEquivalent(e *Exchange, typ string, durable, autoDelete, internal bool, args model.Table) *Error {
	res := v.resourceName("exchange", e.Name)
	if err := assertField(res, "type", erlangAtom(e.Type), erlangAtom(typ)); err != nil {
		return err
	}
	if err := assertField(res, "durable", e.Durable, durable); err != nil {
		return err
	}
	if err := assertField(res, "auto_delete", e.AutoDelete, autoDelete); err != nil {
		return err
	}
	if err := assertField(res, "internal", e.Internal, internal); err != nil {
		return err
	}
	return assertArgs(res, e.Args, args, exchangeEquivalentArgs)
}

func (v *VHost) assertQueueEquivalent(q *Queue, durable, exclusive, autoDelete bool, args model.Table) *Error {
	if q.Exclusive != exclusive {
		return queueLocked(v, q.Name)
	}
	res := v.resourceName("queue", q.Name)
	if err := assertField(res, "durable", q.Durable, durable); err != nil {
		return err
	}
	if err := assertField(res, "auto_delete", q.AutoDelete, autoDelete); err != nil {
		return err
	}
	// Queues stored by releases that did not record the type are classic.
	return assertArgs(res, v.withQueueType(q.Args), args, queueEquivalentArgs)
}

func queueLocked(v *VHost, name string) *Error {
	return errf(CodeResourceLocked, "cannot obtain exclusive access to locked queue '%s' in vhost '%s'. It could be originally declared on another connection or the exclusive property value does not match that of the original declaration.", name, v.Name)
}

// erlangAtom formats an exchange type as RabbitMQ prints the atom: quoted
// when it is not a plain lowercase word, as in ”x-delayed-message”.
func erlangAtom(s string) string {
	plain := s != "" && s[0] >= 'a' && s[0] <= 'z'
	for i := 0; plain && i < len(s); i++ {
		c := s[i]
		plain = c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '@'
	}
	if plain {
		return s
	}
	return "'" + s + "'"
}
