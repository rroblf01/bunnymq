package amqp

import "strings"

// AMQP 0-9-1 protocol constants.

const (
	ProtocolHeader = "AMQP\x00\x00\x09\x01"

	FrameMethod    = 1
	FrameHeader    = 2
	FrameBody      = 3
	FrameHeartbeat = 8
	FrameEnd       = 0xCE

	ClassConnection = 10
	ClassChannel    = 20
	ClassAccess     = 30
	ClassExchange   = 40
	ClassQueue      = 50
	ClassBasic      = 60
	ClassConfirm    = 85
	ClassTx         = 90
)

// Connection methods.
const (
	ConnectionStart          = 10
	ConnectionStartOk        = 11
	ConnectionSecure         = 20
	ConnectionSecureOk       = 21
	ConnectionTune           = 30
	ConnectionTuneOk         = 31
	ConnectionOpen           = 40
	ConnectionOpenOk         = 41
	ConnectionClose          = 50
	ConnectionCloseOk        = 51
	ConnectionBlocked        = 60
	ConnectionUnblocked      = 61
	ConnectionUpdateSecret   = 70
	ConnectionUpdateSecretOk = 71
)

// Channel methods.
const (
	ChannelOpen    = 10
	ChannelOpenOk  = 11
	ChannelFlow    = 20
	ChannelFlowOk  = 21
	ChannelClose   = 40
	ChannelCloseOk = 41
)

// Access methods (deprecated).
const (
	AccessRequest   = 10
	AccessRequestOk = 11
)

// Exchange methods.
const (
	ExchangeDeclare   = 10
	ExchangeDeclareOk = 11
	ExchangeDelete    = 20
	ExchangeDeleteOk  = 21
	ExchangeBind      = 30
	ExchangeBindOk    = 31
	ExchangeUnbind    = 40
	ExchangeUnbindOk  = 51
)

// Queue methods.
const (
	QueueDeclare   = 10
	QueueDeclareOk = 11
	QueueBind      = 20
	QueueBindOk    = 21
	QueuePurge     = 30
	QueuePurgeOk   = 31
	QueueDelete    = 40
	QueueDeleteOk  = 41
	QueueUnbind    = 50
	QueueUnbindOk  = 51
)

// Basic methods.
const (
	BasicQos          = 10
	BasicQosOk        = 11
	BasicConsume      = 20
	BasicConsumeOk    = 21
	BasicCancel       = 30
	BasicCancelOk     = 31
	BasicPublish      = 40
	BasicReturn       = 50
	BasicDeliver      = 60
	BasicGet          = 70
	BasicGetOk        = 71
	BasicGetEmpty     = 72
	BasicAck          = 80
	BasicReject       = 90
	BasicRecoverAsync = 100
	BasicRecover      = 110
	BasicRecoverOk    = 111
	BasicNack         = 120
)

// Confirm methods.
const (
	ConfirmSelect   = 10
	ConfirmSelectOk = 11
)

// Tx methods.
const (
	TxSelect     = 10
	TxSelectOk   = 11
	TxCommit     = 20
	TxCommitOk   = 21
	TxRollback   = 30
	TxRollbackOk = 31
)

// AMQP reply codes.
const (
	ReplySuccess          = 200
	ReplyContentTooLarge  = 311
	ReplyNoRoute          = 312
	ReplyNoConsumers      = 313
	ReplyConnectionForced = 320
	ReplyInvalidPath      = 402
	ReplyAccessRefused    = 403
	ReplyNotFound         = 404
	ReplyResourceLocked   = 405
	ReplyPreconditionFail = 406
	ReplyFrameError       = 501
	ReplySyntaxError      = 502
	ReplyCommandInvalid   = 503
	ReplyChannelError     = 504
	ReplyUnexpectedFrame  = 505
	ReplyResourceError    = 506
	ReplyNotAllowed       = 530
	ReplyNotImplemented   = 540
	ReplyInternalError    = 541
)

var replyNames = map[uint16]string{
	ReplyContentTooLarge: "CONTENT_TOO_LARGE", ReplyNoRoute: "NO_ROUTE", ReplyNoConsumers: "NO_CONSUMERS",
	ReplyConnectionForced: "CONNECTION_FORCED", ReplyInvalidPath: "INVALID_PATH",
	ReplyAccessRefused: "ACCESS_REFUSED", ReplyNotFound: "NOT_FOUND", ReplyResourceLocked: "RESOURCE_LOCKED",
	ReplyPreconditionFail: "PRECONDITION_FAILED", ReplyFrameError: "FRAME_ERROR",
	ReplySyntaxError: "SYNTAX_ERROR", ReplyCommandInvalid: "COMMAND_INVALID", ReplyChannelError: "CHANNEL_ERROR",
	ReplyUnexpectedFrame: "UNEXPECTED_FRAME", ReplyResourceError: "RESOURCE_ERROR",
	ReplyNotAllowed: "NOT_ALLOWED", ReplyNotImplemented: "NOT_IMPLEMENTED", ReplyInternalError: "INTERNAL_ERROR",
}

// replyText formats a channel.close or connection.close reply text the way
// RabbitMQ does: the reply code's name, " - ", then the explanation. Texts
// that already carry the name are returned unchanged.
func replyText(code uint16, text string) string {
	s := fullReplyText(code, text)
	if len(s) > 255 {
		// A short string: RabbitMQ cuts longer texts to 252 bytes and "...".
		s = s[:252] + "..."
	}
	return s
}

func fullReplyText(code uint16, text string) string {
	name, ok := replyNames[code]
	if !ok || strings.HasPrefix(text, name) {
		return text
	}
	if text == "" {
		return name
	}
	return name + " - " + text
}
