package amqp

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// ServerConfig controls AMQP 0-9-1 connection negotiation.
type ServerConfig struct {
	FrameMax       uint32
	ChannelMax     uint16
	Heartbeat      uint16
	MaxMessageSize int64
	Version        string
	NodeName       string
	ClusterName    string
}

func (c *ServerConfig) defaults() {
	if c.FrameMax == 0 {
		c.FrameMax = 131072
	}
	if c.FrameMax < 4096 {
		c.FrameMax = 4096
	}
	if c.ChannelMax == 0 {
		c.ChannelMax = 2047
	}
	if c.Heartbeat == 0 {
		c.Heartbeat = 60
	}
	if c.MaxMessageSize == 0 {
		c.MaxMessageSize = 128 << 20
	}
	if c.Version == "" {
		c.Version = "dev"
	}
}

// Server accepts AMQP 0-9-1 connections.
type Server struct {
	Broker *broker.Broker
	// Config must be set before the first connection, which fills in its
	// defaults.
	Config ServerConfig

	defaultsOnce sync.Once
}

// Serve performs the AMQP 0-9-1 handshake and serves the connection until it
// closes. The protocol header is read from br.
func (s *Server) Serve(nc net.Conn, br *bufio.Reader) { s.serve(nc, br, "", nil) }

// ServeDirect serves a direct connection: one the broker opened to itself,
// over an in-memory pipe, for a shovel or federation link. Like RabbitMQ's
// direct connections it is trusted: it logs in as user without a password
// and is not subject to permissions. user is shown as "none" by RabbitMQ.
func (s *Server) ServeDirect(nc net.Conn, user string) {
	s.serve(nc, bufio.NewReader(nc), user, nil)
}

// ServeDirectNamed is ServeDirect that also tells named the connection's
// name (its pid) once the client has logged in.
func (s *Server) ServeDirectNamed(nc net.Conn, user string, named func(string)) {
	s.serve(nc, bufio.NewReader(nc), user, named)
}

func (s *Server) serve(nc net.Conn, br *bufio.Reader, direct string, named func(string)) {
	s.defaultsOnce.Do(s.Config.defaults)
	cfg := s.Config
	c := &amqpConn{
		srv:        s,
		nc:         nc,
		br:         br,
		bw:         bufio.NewWriterSize(nc, 32<<10),
		frameMax:   cfg.FrameMax,
		channelMax: cfg.ChannelMax,
		heartbeat:  cfg.Heartbeat,
		channels:   make(map[uint16]*channel),
		done:       make(chan struct{}),
		direct:     direct != "",
		directUser: direct,
		named:      named,
	}
	_ = nc.SetDeadline(time.Now().Add(10 * time.Second))

	header := make([]byte, 8)
	if _, err := io.ReadFull(br, header); err != nil {
		nc.Close()
		return
	}
	if string(header) != ProtocolHeader {
		nc.Close()
		return
	}
	if err := c.handshake(); err != nil {
		c.handshakeFailure(err)
		if c.mechanism != "" {
			// RabbitMQ reports the end of any connection that got as far as
			// authenticating.
			c.emitConnectionClosed()
		}
		return
	}
	_ = nc.SetDeadline(time.Time{})
	c.baseCtx = fmt.Sprintf("%d", c.id)
	go c.writer()
	go c.heartbeatLoop()
	c.readLoop()
}

type amqpConn struct {
	srv *Server
	nc  net.Conn
	br  *bufio.Reader
	bw  *bufio.Writer

	writeMu sync.Mutex

	frameMax   uint32
	channelMax uint16
	heartbeat  uint16

	user      string
	vhostName string
	vhost     *broker.VHost
	baseCtx   string

	channels map[uint16]*channel
	chMu     sync.Mutex

	out  chan [][]byte
	done chan struct{}
	once sync.Once

	// queued counts the bytes waiting for the writer. Above writeHighWater
	// the connection's consumers stop receiving deliveries, so a client that
	// reads slowly cannot stall a queue shared with other consumers; once the
	// writer drains below writeLowWater their queues are woken.
	queued    atomic.Int64
	congested atomic.Bool

	// published is set by the reader when a message was published; the
	// reader then stops while a resource alarm is in effect (blocked).
	published bool
	blocked   atomic.Bool

	id          uint64
	lastRead    atomic.Int64
	clientProps model.Table
	// clientPropKeys, mechanism and pid describe the connection in the
	// event exchange's events.
	clientPropKeys []string
	mechanism      string
	pid            string

	// direct marks a trusted connection from the broker itself.
	direct     bool
	directUser string
	// named is told the connection's name once it is known.
	named func(string)

	// expiry closes the connection when the user's credentials (an OAuth 2
	// token) expire.
	expiryMu sync.Mutex
	expiry   *time.Timer
}

// startExpiryTimer (re)arms the credential expiry timer, as RabbitMQ's
// maybe_start_credential_expiry_timer.
func (c *amqpConn) startExpiryTimer() {
	c.expiryMu.Lock()
	defer c.expiryMu.Unlock()
	if c.expiry != nil {
		c.expiry.Stop()
		c.expiry = nil
	}
	at := c.srv.Broker.Auth().Expiry(c.user)
	if at.IsZero() {
		return
	}
	c.expiry = time.AfterFunc(max(0, time.Until(at)), func() {
		select {
		case <-c.done:
		default:
			c.forceClose("credential expired")
		}
	})
}

func (c *amqpConn) vhostRefusal(berr *auth.BackendError) string {
	msg := "access to vhost '" + c.vhostName + "' refused for user '" + c.user + "'"
	if berr != nil {
		msg = berr.Describe(msg, 0)
	}
	return msg
}

// updateSecret handles connection.update-secret.
func (c *amqpConn) updateSecret(secret string) bool {
	a := c.srv.Broker.Auth()
	if err := a.UpdateSecret(c.user, secret); err != nil {
		text := "Secret update failed"
		if errors.Is(err, auth.ErrSecretRefused) {
			text = "New secret was refused by one of the backends"
		}
		c.protocolError(ReplyNotAllowed, text)
		return false
	}
	if ok, berr := a.CheckVHostFrom(c.user, c.vhostName, c.nc.RemoteAddr(), nil); !ok {
		c.protocolError(ReplyNotAllowed, c.vhostRefusal(berr))
		return false
	}
	c.chMu.Lock()
	for _, ch := range c.channels {
		ch.clearPermCache()
	}
	c.chMu.Unlock()
	if err := c.writeDirect(EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionUpdateSecretOk, nil))); err != nil {
		return false
	}
	c.startExpiryTimer()
	return true
}

// forceClose closes the connection from the server side, as the management
// API's DELETE /api/connections/{name} does in RabbitMQ.
func (c *amqpConn) forceClose(reason string) {
	if reason == "" {
		reason = "Closed via management plugin"
	}
	w := NewWriter()
	w.U16(ReplyConnectionForced)
	w.ShortStr("CONNECTION_FORCED - " + reason)
	w.U16(0)
	w.U16(0)
	c.sendAndClose(EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionClose, w.Bytes())))
}

// channelInfo reports the open channels for the management API.
func (c *amqpConn) channelInfo() []broker.ChannelInfo {
	c.chMu.Lock()
	chs := make([]*channel, 0, len(c.channels))
	for _, ch := range c.channels {
		chs = append(chs, ch)
	}
	c.chMu.Unlock()
	out := make([]broker.ChannelInfo, 0, len(chs))
	for _, ch := range chs {
		ch.mu.Lock()
		info := broker.ChannelInfo{
			Number:              int(ch.id),
			Prefetch:            int(ch.perConsumerPrefetch),
			GlobalPrefetch:      int(ch.globalPrefetch.Load()),
			Unacked:             len(ch.unacked),
			Consumers:           len(ch.consumers),
			Confirm:             ch.confirm,
			Transactional:       ch.tx,
			UncommittedMessages: len(ch.txPending),
			UncommittedAcks:     len(ch.txSettles),
			State:               "running",
		}
		if ch.closed {
			info.State = "closing"
		}
		ch.mu.Unlock()
		out = append(out, info)
	}
	return out
}

func (c *amqpConn) handshake() error {
	if err := c.sendStart(); err != nil {
		return err
	}
	f, err := ReadFrame(c.br, 128<<20)
	if err != nil {
		return err
	}
	if f.Type != FrameMethod || f.Channel != 0 {
		return errors.New("amqp: expected connection.start-ok")
	}
	classID, methodID, r, err := DecodeMethod(f.Payload)
	if err != nil {
		return err
	}
	if classID != ClassConnection || methodID != ConnectionStartOk {
		return fmt.Errorf("amqp: unexpected method %d.%d", classID, methodID)
	}
	c.clientProps, c.clientPropKeys = r.TableKeys()
	mechanism := r.ShortStr()
	response := r.LongStr()
	_ = r.ShortStr() // locale
	if r.Err() != nil {
		return r.Err()
	}
	username, password, err := parseSASL(mechanism, response)
	if err != nil {
		return err
	}
	c.mechanism = mechanism
	c.pid = c.newPid()
	if c.named != nil {
		c.named(c.pid)
	}
	var name string
	ok := true
	if c.direct {
		name = c.directUser
	} else {
		name, ok = c.srv.Broker.Auth().Login(auth.LoginRequest{Username: username, Password: password, Remote: c.nc.RemoteAddr()})
	}
	if !ok {
		c.emitAuthentication(false, username)
		return &authError{text: "ACCESS_REFUSED - Login was refused using authentication mechanism " + mechanism + ". For details see the broker logfile."}
	}
	c.user = name
	username = name
	if !c.direct {
		c.emitAuthentication(true, username)
	}

	if err := c.sendTune(); err != nil {
		return err
	}
	f, err = ReadFrame(c.br, 128<<20)
	if err != nil {
		return err
	}
	if f.Type != FrameMethod {
		return errors.New("amqp: expected connection.tune-ok")
	}
	classID, methodID, r, err = DecodeMethod(f.Payload)
	if err != nil {
		return err
	}
	if classID != ClassConnection || methodID != ConnectionTuneOk {
		return fmt.Errorf("amqp: unexpected method %d.%d", classID, methodID)
	}
	clientChannelMax := r.U16()
	clientFrameMax := r.U32()
	clientHeartbeat := r.U16()
	if r.Err() != nil {
		return r.Err()
	}
	if clientChannelMax > 0 && clientChannelMax < c.channelMax {
		c.channelMax = clientChannelMax
	}
	if clientFrameMax > 0 && clientFrameMax < c.frameMax {
		c.frameMax = clientFrameMax
	}
	if c.frameMax < 4096 {
		c.frameMax = 4096
	}
	switch {
	case clientHeartbeat == 0:
		c.heartbeat = 0
	case c.heartbeat == 0:
		c.heartbeat = clientHeartbeat
	case clientHeartbeat < c.heartbeat:
		c.heartbeat = clientHeartbeat
	}

	f, err = ReadFrame(c.br, c.frameMax)
	if err != nil {
		return err
	}
	if f.Type != FrameMethod {
		return errors.New("amqp: expected connection.open")
	}
	classID, methodID, r, err = DecodeMethod(f.Payload)
	if err != nil {
		return err
	}
	if classID != ClassConnection || methodID != ConnectionOpen {
		return fmt.Errorf("amqp: unexpected method %d.%d", classID, methodID)
	}
	c.vhostName = r.ShortStr()
	_ = r.ShortStr()
	_ = r.U8()
	if r.Err() != nil {
		return r.Err()
	}
	if lerr := c.srv.Broker.CheckUserConnections(c.user); lerr != nil && !c.direct {
		return &authError{code: ReplyNotAllowed, text: "NOT_ALLOWED - " + lerr.Error()}
	}
	v, ok := c.srv.Broker.VHost(c.vhostName)
	if !ok {
		return &authError{code: ReplyNotAllowed, text: "NOT_ALLOWED - vhost " + c.vhostName + " not found"}
	}
	if c.direct {
		// Trusted.
	} else if ok, berr := c.srv.Broker.Auth().CheckVHostFrom(c.user, c.vhostName, c.nc.RemoteAddr(), nil); !ok {
		return &authError{code: ReplyNotAllowed, text: "NOT_ALLOWED - " + c.vhostRefusal(berr)}
	}
	c.vhost = v

	// Register the connection, enforcing the vhost and user connection
	// limits, before it is accepted.
	c.out = make(chan [][]byte, 128)
	_, isTLS := c.nc.(*tls.Conn)
	id, lerr := c.srv.Broker.AdmitConnection(broker.ConnectionInfo{
		Stats:            broker.StatsOf(c.nc),
		Protocol:         c.protocolName(),
		Direct:           c.direct,
		PID:              c.pid,
		Remote:           c.nc.RemoteAddr().String(),
		Local:            c.nc.LocalAddr().String(),
		User:             c.user,
		VHost:            c.vhostName,
		State:            "running",
		ClientProperties: c.clientProps,
		Heartbeat:        int(c.heartbeat),
		FrameMax:         int(c.frameMax),
		ChannelMax:       int(c.channelMax),
		TLS:              isTLS,
		Close:            c.forceClose,
		ChannelInfo:      c.channelInfo,
		Blocked:          c.blocked.Load,
	})
	if lerr != nil {
		return &authError{code: ReplyNotAllowed, text: "NOT_ALLOWED - " + lerr.Error()}
	}
	c.id = id
	c.emitConnectionCreated()
	c.startExpiryTimer()

	// connection.open-ok
	w := NewWriter()
	w.ShortStr("")
	if err := c.writeDirect(EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionOpenOk, w.Bytes()))); err != nil {
		c.srv.Broker.UnregisterConnection(id)
		return err
	}
	return nil
}

type authError struct {
	code uint16
	text string
}

func (e *authError) Error() string { return e.text }

func (c *amqpConn) handshakeFailure(err error) {
	code := uint16(ReplyAccessRefused)
	text := "ACCESS_REFUSED - " + err.Error()
	var ae *authError
	if errors.As(err, &ae) {
		text = ae.text
		if ae.code != 0 {
			code = ae.code
		}
	}
	w := NewWriter()
	w.U16(code)
	w.ShortStr(replyText(code, text))
	w.U16(0)
	w.U16(0)
	_ = c.writeDirect(EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionClose, w.Bytes())))
	c.nc.Close()
}

func parseSASL(mechanism string, response []byte) (string, string, error) {
	switch mechanism {
	case "PLAIN":
		parts := bytes.Split(response, []byte{0})
		if len(parts) < 3 {
			return "", "", errors.New("invalid PLAIN response")
		}
		return string(parts[1]), string(parts[2]), nil
	case "AMQPLAIN":
		r := NewReader(response)
		table := r.Table()
		if r.Err() != nil || table == nil {
			return "", "", errors.New("invalid AMQPLAIN response")
		}
		login, _ := table["LOGIN"].(string)
		password, _ := table["PASSWORD"].(string)
		if login == "" {
			return "", "", errors.New("invalid AMQPLAIN credentials")
		}
		return login, password, nil
	default:
		return "", "", fmt.Errorf("unsupported SASL mechanism %q", mechanism)
	}
}

func (c *amqpConn) sendStart() error {
	w := NewWriter()
	w.U8(0)
	w.U8(9)
	caps := model.Table{
		"publisher_confirms":           true,
		"exchange_exchange_bindings":   true,
		"basic.nack":                   true,
		"consumer_cancel_notify":       true,
		"connection.blocked":           true,
		"consumer_priorities":          true,
		"authentication_failure_close": true,
		"per_consumer_qos":             true,
		"direct_reply_to":              true,
	}
	props := model.Table{
		"product":      "BunnyMQ",
		"version":      c.srv.Config.Version,
		"platform":     "Go",
		"copyright":    "Copyright (c) 2026 Ricardo Robles Fernández",
		"information":  "https://github.com/rroblf01/bunnymq",
		"capabilities": caps,
	}
	if c.srv.Config.ClusterName != "" {
		props["cluster_name"] = c.srv.Config.ClusterName
	}
	w.Table(props)
	w.LongStr([]byte("PLAIN AMQPLAIN"))
	w.LongStr([]byte("en_US"))
	return c.writeDirect(EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionStart, w.Bytes())))
}

func (c *amqpConn) sendTune() error {
	w := NewWriter()
	w.U16(c.channelMax)
	w.U32(c.frameMax)
	w.U16(c.heartbeat)
	return c.writeDirect(EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionTune, w.Bytes())))
}

func (c *amqpConn) writeDirect(frames ...[]byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	for _, f := range frames {
		if _, err := c.bw.Write(f); err != nil {
			return err
		}
	}
	return c.bw.Flush()
}

func (c *amqpConn) writer() {
	for {
		select {
		case batch := <-c.out:
			c.writeMu.Lock()
			var n int64
			for _, f := range batch {
				n += int64(len(f))
				if _, err := c.bw.Write(f); err != nil {
					c.writeMu.Unlock()
					c.close()
					return
				}
			}
			if len(c.out) == 0 {
				if err := c.bw.Flush(); err != nil {
					c.writeMu.Unlock()
					c.close()
					return
				}
			}
			c.writeMu.Unlock()
			if c.queued.Add(-n) < writeLowWater && c.congested.Load() && c.congested.CompareAndSwap(true, false) {
				c.wakeConsumers()
			}
		case <-c.done:
			c.writeMu.Lock()
			_ = c.bw.Flush()
			c.writeMu.Unlock()
			return
		}
	}
}

const (
	writeHighWater = 4 << 20
	writeLowWater  = 1 << 20
)

// writable reports whether deliveries may be queued for this connection.
func (c *amqpConn) writable() bool {
	if c.queued.Load() < writeHighWater {
		return true
	}
	c.congested.Store(true)
	// The writer may have drained meanwhile; it only wakes consumers when it
	// sees the flag, so check again.
	return c.queued.Load() < writeLowWater
}

// wakeConsumers tells the queues of every consumer on the connection that it
// can take deliveries again.
func (c *amqpConn) wakeConsumers() {
	c.chMu.Lock()
	var queues []*broker.Queue
	for _, ch := range c.channels {
		ch.mu.Lock()
		for _, cons := range ch.consumers {
			queues = append(queues, cons.Queue)
		}
		ch.mu.Unlock()
	}
	c.chMu.Unlock()
	for _, q := range queues {
		q.Notify()
	}
}

func (c *amqpConn) send(batch [][]byte) error {
	var n int64
	for _, f := range batch {
		n += int64(len(f))
	}
	c.queued.Add(n)
	select {
	case c.out <- batch:
		return nil
	case <-c.done:
		c.queued.Add(-n)
		return errors.New("amqp: connection closed")
	}
}

func (c *amqpConn) heartbeatLoop() {
	if c.heartbeat == 0 {
		return
	}
	period := time.Duration(c.heartbeat) * time.Second / 2
	if period < time.Second {
		period = time.Second
	}
	t := time.NewTicker(period)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			_ = c.send([][]byte{EncodeFrame(FrameHeartbeat, 0, nil)})
		case <-c.done:
			return
		}
	}
}

func (c *amqpConn) readLoop() {
	for {
		if c.heartbeat > 0 {
			_ = c.nc.SetReadDeadline(time.Now().Add(time.Duration(c.heartbeat) * 2 * time.Second))
		}
		f, err := ReadFrame(c.br, c.frameMax)
		if err != nil {
			c.close()
			return
		}
		c.lastRead.Store(time.Now().UnixNano())
		if f.Type == FrameHeartbeat {
			continue
		}
		if f.Channel == 0 {
			if f.Type != FrameMethod {
				c.protocolError(ReplyUnexpectedFrame, "unexpected frame on channel 0")
				return
			}
			if !c.handleConnectionFrame(f) {
				return
			}
			continue
		}
		ch, ok := c.channel(f.Channel)
		if !ok {
			if f.Type == FrameMethod {
				classID, methodID, r, err := DecodeMethod(f.Payload)
				if err == nil && classID == ClassChannel {
					switch methodID {
					case ChannelOpen:
						ch = c.openChannel(f.Channel, r)
						if ch == nil {
							return
						}
						continue
					case ChannelCloseOk:
						// The peer is acknowledging a channel.close we already
						// sent; the channel is gone, so ignore it.
						continue
					case ChannelClose:
						w := NewWriter()
						_ = c.send([][]byte{EncodeFrame(FrameMethod, f.Channel, EncodeMethod(ClassChannel, ChannelCloseOk, w.Bytes()))})
						continue
					}
				}
			}
			c.protocolError(ReplyChannelError, "channel is not open")
			return
		}
		if !ch.handleFrame(f) {
			// channel error already sent
			continue
		}
		if c.published {
			c.published = false
			if !c.srv.Broker.Alarms().Throttle(c.done, &c.blocked, c.notifyBlocked) {
				return
			}
		}
	}
}

// notifyBlocked sends connection.blocked (with the alarm reason) or, for an
// empty reason, connection.unblocked to clients that support them.
func (c *amqpConn) notifyBlocked(reason string) {
	caps, _ := c.clientProps["capabilities"].(model.Table)
	if on, _ := caps["connection.blocked"].(bool); !on {
		return
	}
	if reason == "" {
		_ = c.send([][]byte{EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionUnblocked, nil))})
		return
	}
	w := NewWriter()
	w.ShortStr(reason)
	_ = c.send([][]byte{EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionBlocked, w.Bytes()))})
}

func (c *amqpConn) handleConnectionFrame(f *Frame) bool {
	classID, methodID, r, err := DecodeMethod(f.Payload)
	if err != nil {
		c.protocolError(ReplySyntaxError, err.Error())
		return false
	}
	if classID != ClassConnection {
		c.protocolError(ReplyCommandInvalid, "unexpected class on channel 0")
		return false
	}
	switch methodID {
	case ConnectionClose:
		_ = r.U16()
		_ = r.ShortStr()
		_ = r.U16()
		_ = r.U16()
		w := NewWriter()
		_ = c.writeDirect(EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionCloseOk, w.Bytes())))
		c.close()
		return false
	case ConnectionCloseOk:
		c.close()
		return false
	case ConnectionBlocked, ConnectionUnblocked:
		return true
	case ConnectionUpdateSecret:
		secret := r.LongStr()
		_ = r.ShortStr() // reason
		if r.Err() != nil {
			c.protocolError(ReplySyntaxError, r.Err().Error())
			return false
		}
		return c.updateSecret(string(secret))
	default:
		c.protocolError(ReplyCommandInvalid, "unexpected connection method")
		return false
	}
}

func (c *amqpConn) openChannel(id uint16, r *Reader) *channel {
	if c.channelMax > 0 && id > c.channelMax {
		c.protocolError(ReplyChannelError, "channel number out of range")
		return nil
	}
	_ = r.ShortStr()
	if text, ok := c.srv.Broker.AdmitChannel(c.id); !ok {
		c.protocolError(ReplyNotAllowed, text)
		return nil
	}
	ch := newChannel(c, id)
	ch.pid = c.newPid()
	c.chMu.Lock()
	c.channels[id] = ch
	c.chMu.Unlock()
	c.srv.Broker.Stats().ChannelsOpened.Add(1)
	ch.emitCreated()
	w := NewWriter()
	w.LongStr(nil)
	if err := c.send([][]byte{EncodeFrame(FrameMethod, id, EncodeMethod(ClassChannel, ChannelOpenOk, w.Bytes()))}); err != nil {
		return nil
	}
	return ch
}

func (c *amqpConn) channel(id uint16) (*channel, bool) {
	c.chMu.Lock()
	defer c.chMu.Unlock()
	ch, ok := c.channels[id]
	return ch, ok
}

func (c *amqpConn) removeChannel(id uint16) {
	c.chMu.Lock()
	if ch, ok := c.channels[id]; ok {
		delete(c.channels, id)
		ch.emitClosed()
		c.srv.Broker.Stats().ChannelsClosed.Add(1)
		c.srv.Broker.UpdateConnection(c.id, func(ci *broker.ConnectionInfo) {
			if ci.Channels > 0 {
				ci.Channels--
			}
		})
	}
	c.chMu.Unlock()
}

func (c *amqpConn) protocolError(code uint16, text string) {
	w := NewWriter()
	w.U16(code)
	w.ShortStr(replyText(code, text))
	w.U16(0)
	w.U16(0)
	c.sendAndClose(EncodeFrame(FrameMethod, 0, EncodeMethod(ClassConnection, ConnectionClose, w.Bytes())))
}

func (c *amqpConn) sendAndClose(frames ...[]byte) {
	c.writeMu.Lock()
	for _, f := range frames {
		_, _ = c.bw.Write(f)
	}
	_ = c.bw.Flush()
	c.writeMu.Unlock()
	c.close()
}

func (c *amqpConn) close() {
	c.once.Do(func() {
		close(c.done)
		c.expiryMu.Lock()
		if c.expiry != nil {
			c.expiry.Stop()
		}
		c.expiryMu.Unlock()
		c.chMu.Lock()
		chs := make([]*channel, 0, len(c.channels))
		for _, ch := range c.channels {
			chs = append(chs, ch)
		}
		c.channels = make(map[uint16]*channel)
		c.chMu.Unlock()
		c.srv.Broker.Stats().ChannelsClosed.Add(uint64(len(chs)))
		for _, ch := range chs {
			ch.cleanup()
			ch.emitClosed()
		}
		if c.vhost != nil {
			c.vhost.DeleteExclusive(c.baseCtx)
		}
		c.srv.Broker.UnregisterConnection(c.id)
		c.emitConnectionClosed()
		_ = c.nc.Close()
	})
}

func (c *amqpConn) protocolName() string {
	if c.direct {
		return "Direct 0-9-1"
	}
	return "AMQP 0-9-1"
}
