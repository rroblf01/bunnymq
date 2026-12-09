package broker

import (
	"fmt"
	"math"

	"github.com/rroblf01/bunnymq/internal/model"
)

// validateQueueArgs checks the queue arguments RabbitMQ validates on declare
// (rabbit_amqqueue:check_arguments) and returns a PRECONDITION_FAILED error
// worded like RabbitMQ's. Unknown arguments are accepted, as in RabbitMQ.
func validateQueueArgs(vhost, queue string, args model.Table) *Error {
	invalid := func(key, detail string) *Error {
		return errf(CodePreconditionFail, "invalid arg '%s' for queue '%s' in vhost '%s': %s", key, queue, vhost, detail)
	}
	integer := func(key string, positive bool, maxValue int64) *Error {
		v, ok := args[key]
		if !ok {
			return nil
		}
		n, isInt := wholeNumber(v)
		switch {
		case !isInt:
			return invalid(key, fmt.Sprintf("\"expected integer, got %s\"", fieldType(v)))
		case n < 0:
			return invalid(key, fmt.Sprintf("{value_negative,%d}", n))
		case n == 0 && positive:
			return invalid(key, "{value_zero,0}")
		case maxValue > 0 && n > maxValue:
			return invalid(key, fmt.Sprintf("{max_value_exceeded,%d}", n))
		}
		return nil
	}
	for _, check := range []struct {
		key      string
		positive bool
		max      int64
	}{
		{"x-expires", true, 0},
		{"x-message-ttl", false, 0},
		{"x-max-length", false, 0},
		{"x-max-length-bytes", false, 0},
		{"x-max-priority", false, 255},
	} {
		if err := integer(check.key, check.positive, check.max); err != nil {
			return err
		}
	}
	str := func(key string) *Error {
		if v, ok := args[key]; ok {
			if _, isStr := v.(string); !isStr {
				return errf(CodePreconditionFail, "invalid type '%s' for arg '%s' in queue '%s' in vhost '%s'", fieldType(v), key, queue, vhost)
			}
		}
		return nil
	}
	for _, key := range []string{"x-dead-letter-exchange", "x-dead-letter-routing-key", "x-overflow", "x-queue-mode", "x-queue-type", "x-dead-letter-strategy", "x-queue-leader-locator"} {
		if err := str(key); err != nil {
			return err
		}
	}
	if _, ok := args["x-dead-letter-routing-key"]; ok {
		if _, hasDLX := args["x-dead-letter-exchange"]; !hasDLX {
			return invalid("x-dead-letter-routing-key", "routing_key_but_no_dlx_defined")
		}
	}
	oneOf := func(key string, allowed ...string) *Error {
		v, ok := args[key].(string)
		if !ok {
			return nil
		}
		for _, a := range allowed {
			if v == a {
				return nil
			}
		}
		return invalid(key, "invalid_"+map[string]string{
			"x-overflow": "overflow", "x-queue-mode": "queue_mode", "x-queue-type": "queue_type",
		}[key])
	}
	if err := oneOf("x-overflow", "drop-head", "reject-publish", "reject-publish-dlx"); err != nil {
		return err
	}
	if err := oneOf("x-queue-mode", "default", "lazy"); err != nil {
		return err
	}
	if err := oneOf("x-queue-type", "classic", "quorum", "stream"); err != nil {
		return err
	}
	queueType, _ := args["x-queue-type"].(string)
	if queueType == "" {
		queueType = "classic"
	}
	if v, ok := args["x-consumer-timeout"]; ok {
		if err := checkConsumerTimeout(vhost, queue, queueType, v); err != nil {
			return err
		}
	}
	// RabbitMQ 4.3 accepts any x-delivery-limit for quorum queues (a value
	// that is not an integer is ignored) and refuses it for other types.
	if _, ok := args["x-delivery-limit"]; ok && queueType != "quorum" {
		return errf(CodePreconditionFail, "invalid arg 'x-delivery-limit' for queue '%s' in vhost '%s' of queue type rabbit_%s_queue", queue, vhost, queueType)
	}
	if v, ok := args["x-single-active-consumer"]; ok {
		if _, isBool := v.(bool); !isBool {
			return errf(CodePreconditionFail, "invalid type '%s' for arg 'x-single-active-consumer' in queue '%s' in vhost '%s'", fieldType(v), queue, vhost)
		}
	}
	return nil
}

// wholeNumber reports the value of an integer field, accepting floats with no
// fractional part (JSON numbers decoded without UseNumber).
func wholeNumber(v any) (int64, bool) {
	switch x := v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return intArg(x), true
	case float32:
		return int64(x), float64(x) == math.Trunc(float64(x))
	case float64:
		return int64(x), x == math.Trunc(x)
	}
	return 0, false
}

// fieldType names a value's AMQP field type the way RabbitMQ reports it.
func fieldType(v any) string {
	switch v.(type) {
	case string, []byte:
		return "longstr"
	case bool:
		return "bool"
	case float32:
		return "float"
	case float64:
		return "double"
	case model.Table, map[string]any:
		return "table"
	case []any:
		return "array"
	case nil:
		return "void"
	case int8, uint8:
		return "byte"
	case int16, uint16:
		return "short"
	case int32, uint32:
		return "signedint"
	}
	return "long"
}

// withQueueType records the queue type in the arguments like RabbitMQ 4: a
// queue declared without x-queue-type gets the vhost's default queue type
// (classic unless the vhost metadata says otherwise). The caller's table is
// not modified.
func (v *VHost) withQueueType(args model.Table) model.Table {
	if _, ok := args["x-queue-type"]; ok {
		return args
	}
	qt := v.Metadata().DefaultQueueType
	if qt == "" {
		qt = "classic"
	}
	out := make(model.Table, len(args)+1)
	for k, val := range args {
		out[k] = val
	}
	out["x-queue-type"] = qt
	return out
}
