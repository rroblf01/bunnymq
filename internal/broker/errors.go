package broker

import "fmt"

// Error is a protocol-neutral broker error with an AMQP-compatible code.
type Error struct {
	Code uint16
	Text string
	// LimitExceeded marks a refusal by a vhost limit (max-queues), which
	// MQTT reports as "quota exceeded".
	LimitExceeded bool
}

func (e *Error) Error() string { return fmt.Sprintf("%s (%d)", e.Text, e.Code) }

// Broker error codes matching AMQP 0-9-1.
const (
	CodeContentTooLarge  = 311
	CodeNoRoute          = 312
	CodeNoConsumers      = 313
	CodeConnectionForced = 320
	CodeInvalidPath      = 402
	CodeAccessRefused    = 403
	CodeNotFound         = 404
	CodeResourceLocked   = 405
	CodePreconditionFail = 406
	CodeFrameError       = 501
	CodeSyntaxError      = 502
	CodeCommandInvalid   = 503
	CodeChannelError     = 504
	CodeUnexpectedFrame  = 505
	CodeResourceError    = 506
	CodeNotAllowed       = 530
	CodeNotImplemented   = 540
	CodeInternalError    = 541
)

func errf(code uint16, format string, args ...any) *Error {
	return &Error{Code: code, Text: fmt.Sprintf(format, args...)}
}

func errDefaultExchange() *Error {
	return errf(CodeAccessRefused, "operation not permitted on the default exchange")
}
