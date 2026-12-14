package stream

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"github.com/rroblf01/bunnymq/internal/model"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rroblf01/bunnymq/internal/amqp"
	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/store"
)

// Server serves stream protocol connections.
type Server struct {
	Broker *broker.Broker
	Log    *slog.Logger
	// RabbitMQVersion is the version announced in the peer properties:
	// clients enable features by the server version.
	RabbitMQVersion string
	// AdvertisedHost and AdvertisedPort are the broker address Metadata and
	// Open return (the host name and Port when empty).
	AdvertisedHost string
	AdvertisedPort int
	Port           int
	// FrameMax and Heartbeat are offered in Tune (seconds; 0 disables).
	FrameMax  uint32
	Heartbeat uint32
	// AnonymousUser and AnonymousPass are the credentials of SASL
	// ANONYMOUS, offered when AnonymousUser is set.
	AnonymousUser string
	AnonymousPass string

	sacMu  sync.Mutex
	groups map[string]*sacGroup
}

func (s *Server) advertisedHost() string {
	if s.AdvertisedHost != "" {
		return s.AdvertisedHost
	}
	if h, err := os.Hostname(); err == nil {
		return h
	}
	return "localhost"
}

func (s *Server) advertisedPort() int {
	if s.AdvertisedPort != 0 {
		return s.AdvertisedPort
	}
	if s.Port != 0 {
		return s.Port
	}
	return 5552
}

// preOpenFrameMax bounds frames before tuning.
const preOpenFrameMax = 1 << 20

type conn struct {
	srv  *Server
	nc   net.Conn
	br   *bufio.Reader
	out  chan []byte
	done chan struct{}
	once sync.Once
	// writerDone is closed once the writer has flushed and stopped.
	writerDone chan struct{}

	user      string
	v         *broker.VHost
	connID    uint64
	frameMax  uint32
	heartbeat uint32
	throttle  *broker.ConnThrottle
	deliverV2 bool
	props     map[string]string

	pid         string
	connectedAt time.Time

	mu         sync.Mutex
	publishers map[uint8]*publisher
	subs       map[uint8]*subscription
	watched    map[*store.StreamLog]bool
	corr       uint32                     // last server-initiated correlation id
	updates    map[uint32]*consumerUpdate // ConsumerUpdate requests awaiting a response

	cmu      sync.Mutex
	confirms map[uint8][]uint64
	cwake    chan struct{}
}

type publisher struct {
	id     uint8
	ref    string
	stream string
	q      *broker.Queue

	published, confirmed, errored atomic.Uint64
}

// Serve runs one connection.
func (s *Server) Serve(nc net.Conn, br *bufio.Reader) {
	c := &conn{
		srv: s, nc: nc, br: br, out: make(chan []byte, 256), done: make(chan struct{}), writerDone: make(chan struct{}),
		frameMax: preOpenFrameMax, throttle: broker.NewConnThrottle(),
		publishers: map[uint8]*publisher{}, subs: map[uint8]*subscription{},
		watched: map[*store.StreamLog]bool{}, updates: map[uint32]*consumerUpdate{},
		confirms: map[uint8][]uint64{}, cwake: make(chan struct{}, 1),
	}
	go c.writer()
	_ = nc.SetDeadline(time.Now().Add(30 * time.Second))
	if !c.handshake() {
		c.close()
		return
	}
	_ = nc.SetDeadline(time.Time{})
	go c.confirmLoop()
	if c.heartbeat > 0 {
		go c.heartbeatLoop()
	}
	c.readLoop()
	c.close()
}

// close ends the connection: subscriptions and publishers go away.
func (c *conn) close() {
	c.once.Do(func() {
		close(c.done)
		c.throttle.Kill()
		// Let the writer flush what is queued (a final response or Close).
		_ = c.nc.SetWriteDeadline(time.Now().Add(time.Second))
		<-c.writerDone
		_ = c.nc.Close()
		c.mu.Lock()
		subs := make([]*subscription, 0, len(c.subs))
		for _, s := range c.subs {
			subs = append(subs, s)
		}
		c.subs = map[uint8]*subscription{}
		c.publishers = map[uint8]*publisher{}
		c.mu.Unlock()
		if c.connID != 0 {
			c.emitConnectionClosed()
		}
		for _, s := range subs {
			c.removeSubscription(s)
		}
		if c.connID != 0 {
			c.srv.Broker.UnregisterConnection(c.connID)
		}
	})
}

func (c *conn) forceClose(string) { c.close() }

// send queues a frame for the writer; it gives up once the connection ends.
func (c *conn) send(frame []byte) bool {
	select {
	case c.out <- frame:
		return true
	case <-c.done:
		return false
	}
}

// Large frames (Deliver frames of a chunk) go back to a pool once written.
// A frame sent to c.out belongs to the writer: no sender touches it again.
var deliverBufs sync.Pool

const minPooledFrame = 32 << 10

func getDeliverBuf(n int) []byte {
	if n >= minPooledFrame {
		if p, ok := deliverBufs.Get().(*[]byte); ok && cap(*p) >= n {
			return (*p)[:0]
		}
	}
	return make([]byte, 0, n)
}

func putDeliverBuf(f []byte) {
	if c := cap(f); c >= minPooledFrame && c <= 4<<20 {
		f = f[:0]
		deliverBufs.Put(&f)
	}
}

func (c *conn) writer() {
	defer close(c.writerDone)
	bw := bufio.NewWriterSize(c.nc, 64<<10)
	for {
		select {
		case f := <-c.out:
			if _, err := bw.Write(f); err != nil {
				go c.close()
				return
			}
			putDeliverBuf(f)
			if len(c.out) == 0 {
				if err := bw.Flush(); err != nil {
					go c.close()
					return
				}
			}
		case <-c.done:
			// Flush what is queued (a final Close or error response).
			for {
				select {
				case f := <-c.out:
					_, _ = bw.Write(f)
				default:
					_ = bw.Flush()
					return
				}
			}
		}
	}
}

func (c *conn) heartbeatLoop() {
	t := time.NewTicker(time.Duration(c.heartbeat) * time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			c.send(newFrame(cmdHeartbeat, 1).bytesOut())
		case <-c.done:
			return
		}
	}
}

// readFrame reads one frame: its key, version and fields.
func (c *conn) readFrame() (uint16, uint16, *reader, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n < 4 || (c.frameMax != 0 && n > c.frameMax) {
		// The oversized frame is not read: the connection cannot go on.
		c.mu.Lock()
		c.corr++
		corr := c.corr
		c.mu.Unlock()
		w := newFrame(cmdClose, 1)
		w.u32(corr)
		w.u16(codeFrameTooLarge)
		w.str("frame too large")
		c.send(w.bytesOut())
		c.close()
		return 0, 0, nil, io.ErrUnexpectedEOF
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(c.br, buf); err != nil {
		return 0, 0, nil, err
	}
	return binary.BigEndian.Uint16(buf), binary.BigEndian.Uint16(buf[2:]), &reader{b: buf[4:]}, nil
}

// closeWith sends the server's Close and, as RabbitMQ, ends the connection
// once the client responds (or after a few seconds).
func (c *conn) closeWith(code uint16, reason string) {
	c.mu.Lock()
	c.corr++
	corr := c.corr
	c.mu.Unlock()
	w := newFrame(cmdClose, 1)
	w.u32(corr)
	w.u16(code)
	w.str(reason)
	c.send(w.bytesOut())
	_ = c.nc.SetReadDeadline(time.Now().Add(closeTimeout))
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
			break
		}
		buf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
		if _, err := io.ReadFull(c.br, buf); err != nil {
			break
		}
		if len(buf) >= 2 && binary.BigEndian.Uint16(buf) == cmdClose|response {
			break
		}
	}
	c.close()
}

// closeTimeout bounds the wait for the response to the server's Close.
const closeTimeout = 5 * time.Second

// handshake runs PeerProperties, SASL, Tune and Open.
func (c *conn) handshake() bool {
	step := cmdPeerProperties
	var mechanism string
	for {
		key, _, r, err := c.readFrame()
		if err != nil {
			return false
		}
		if key&^response == cmdTune && step == cmdOpen {
			// The client's tuning: the lower values win (0: no limit). The
			// Java client answers with the response key (0x8014), others
			// with the request key; RabbitMQ accepts both.
			fm, hb := r.u32(), r.u32()
			if fm != 0 && (c.srv.FrameMax == 0 || fm < c.srv.FrameMax) {
				c.frameMax = fm
			} else {
				c.frameMax = c.srv.FrameMax
			}
			if hb == 0 || c.srv.Heartbeat == 0 {
				c.heartbeat = 0
			} else {
				c.heartbeat = min(hb, c.srv.Heartbeat)
			}
			continue
		}
		corr := r.u32()
		switch {
		case key == cmdPeerProperties && step == cmdPeerProperties:
			c.props = r.strMap()
			w := reply(cmdPeerProperties, corr)
			w.u16(codeOK)
			w.strMap(map[string]string{
				"cluster_name": c.srv.Broker.ClusterName(),
				"copyright":    "Copyright (c) 2026 Ricardo Robles Fernández",
				"information":  "BunnyMQ, a RabbitMQ-compatible broker. Website: https://github.com/rroblf01/bunnymq",
				"platform":     "BunnyMQ/Go",
				"product":      "RabbitMQ",
				"version":      c.srv.RabbitMQVersion,
			})
			c.send(w.bytesOut())
			step = cmdSaslHandshake
		case key == cmdSaslHandshake && step == cmdSaslHandshake:
			w := reply(cmdSaslHandshake, corr)
			w.u16(codeOK)
			mechs := []string{"PLAIN", "AMQPLAIN"}
			if c.srv.AnonymousUser != "" {
				mechs = []string{"PLAIN", "ANONYMOUS", "AMQPLAIN"}
			}
			w.strs(mechs)
			c.send(w.bytesOut())
			step = cmdSaslAuthenticate
		case key == cmdSaslAuthenticate && step == cmdSaslAuthenticate:
			mechanism = r.str()
			user, pass, code := c.sasl(mechanism, r.bytes())
			if code == codeOK {
				name, ok := c.srv.Broker.Auth().Login(auth.LoginRequest{Username: user, Password: pass, Remote: c.nc.RemoteAddr()})
				if !ok {
					code = codeAuthenticationFailure
				}
				c.emitAuthentication(ok, user, mechanism)
				user = name
			}
			w := reply(cmdSaslAuthenticate, corr)
			w.u16(code)
			c.send(w.bytesOut())
			if code != codeOK {
				return false
			}
			c.user = user
			t := newFrame(cmdTune, 1)
			t.u32(c.srv.FrameMax)
			t.u32(c.srv.Heartbeat)
			c.send(t.bytesOut())
			step = cmdOpen
		case key == cmdOpen && step == cmdOpen:
			vhost := r.str()
			v, ok := c.srv.Broker.VHost(vhost)
			if !ok || !c.srv.Broker.Auth().HasVHostFrom(c.user, vhost, c.nc.RemoteAddr(), nil) {
				w := reply(cmdOpen, corr)
				w.u16(codeVHostAccessFailure)
				c.send(w.bytesOut())
				return false
			}
			c.v = v
			id, lerr := c.srv.Broker.AdmitConnection(broker.ConnectionInfo{
				Stats:    broker.StatsOf(c.nc),
				Protocol: "stream", Remote: c.nc.RemoteAddr().String(), Local: c.nc.LocalAddr().String(),
				User: c.user, VHost: vhost, State: "running", Close: c.forceClose, Blocked: c.throttle.Blocked,
				Heartbeat: int(c.heartbeat), FrameMax: int(c.frameMax),
				Details:          map[string]any{"client_properties": c.props, "auth_mechanism": mechanism},
				ClientProperties: stringTable(c.props),
				StreamClients:    c.streamClients,
			})
			if lerr != nil {
				w := reply(cmdOpen, corr)
				w.u16(codeVHostAccessFailure)
				c.send(w.bytesOut())
				return false
			}
			c.connID = id
			c.pid, c.connectedAt = c.srv.Broker.NewPid(), time.Now()
			c.emitConnectionCreated(mechanism)
			w := reply(cmdOpen, corr)
			w.u16(codeOK)
			w.strMap(map[string]string{
				"advertised_host": c.srv.advertisedHost(),
				"advertised_port": strconv.Itoa(c.srv.advertisedPort()),
			})
			c.send(w.bytesOut())
			return true
		default:
			// RabbitMQ drops a connection that skips a step.
			return false
		}
	}
}

// sasl returns the credentials of a SASL response.
func (c *conn) sasl(mechanism string, resp []byte) (string, string, uint16) {
	switch mechanism {
	case "PLAIN":
		parts := bytes.Split(resp, []byte{0})
		if len(parts) != 3 {
			return "", "", codeSASLError
		}
		return string(parts[1]), string(parts[2]), codeOK
	case "AMQPLAIN":
		t := amqp.NewReader(resp).Table()
		user, _ := t["LOGIN"].(string)
		pass, _ := t["PASSWORD"].(string)
		if user == "" {
			return "", "", codeSASLError
		}
		return user, pass, codeOK
	case "ANONYMOUS":
		if c.srv.AnonymousUser == "" {
			return "", "", codeSASLMechanism
		}
		return c.srv.AnonymousUser, c.srv.AnonymousPass, codeOK
	}
	return "", "", codeSASLMechanism
}

func (c *conn) readLoop() {
	for {
		if c.heartbeat > 0 {
			_ = c.nc.SetReadDeadline(time.Now().Add(time.Duration(c.heartbeat) * 2 * time.Second))
		}
		key, version, r, err := c.readFrame()
		if err != nil {
			return
		}
		if !c.dispatch(key, version, r) {
			return
		}
	}
}

// dispatch handles one command and reports whether the connection goes on.
func (c *conn) dispatch(key, version uint16, r *reader) bool {
	switch key {
	case cmdPublish:
		c.publish(version, r)
		return c.throttle.Wait(c.srv.Broker.Alarms())
	case cmdCredit:
		c.credit(r)
		return true
	case cmdStoreOffset:
		c.storeOffset(r)
		return true
	case cmdHeartbeat:
		return true
	case cmdConsumerUpdate | response:
		c.consumerUpdateResponse(r)
		return true
	case cmdClose | response:
		return false
	}
	corr := r.u32()
	switch key {
	case cmdDeclarePublisher:
		c.declarePublisher(corr, r)
	case cmdQueryPublisherSequence:
		c.queryPublisherSequence(corr, r)
	case cmdDeletePublisher:
		c.deletePublisher(corr, r)
	case cmdSubscribe:
		return c.subscribe(corr, r)
	case cmdUnsubscribe:
		c.unsubscribe(corr, r)
	case cmdQueryOffset:
		c.queryOffset(corr, r)
	case cmdCreate:
		if !c.create(corr, r) {
			return false
		}
	case cmdDelete:
		c.deleteStream(corr, r)
	case cmdMetadata:
		c.metadata(corr, r)
	case cmdRoute:
		c.route(corr, r)
	case cmdPartitions:
		c.partitions(corr, r)
	case cmdExchangeCommandVersions:
		c.exchangeCommandVersions(corr, r)
	case cmdStreamStats:
		c.streamStats(corr, r)
	case cmdCreateSuperStream:
		if !c.createSuperStream(corr, r) {
			return false
		}
	case cmdDeleteSuperStream:
		c.deleteSuperStream(corr, r)
	case cmdResolveOffsetSpec:
		if !c.resolveOffsetSpec(corr, r) {
			return false
		}
	case cmdClose:
		w := reply(cmdClose, corr)
		w.u16(codeOK)
		c.send(w.bytesOut())
		return false
	default:
		c.closeWith(codeUnknownFrame, "unknown frame")
		return false
	}
	if r.bad {
		c.closeWith(codeUnknownFrame, "unknown frame")
		return false
	}
	return true
}

func (c *conn) respond(key uint16, corr uint32, code uint16) {
	w := reply(key, corr)
	w.u16(code)
	c.send(w.bytesOut())
}

func (c *conn) allowed(kind, name, action string) bool {
	return c.srv.Broker.Auth().Can(c.user, c.v.Name, kind, name, action)
}

// stream returns a stream queue of the connection's vhost.
func (c *conn) stream(name string) (*broker.Queue, bool) {
	q, ok := c.v.Queue(name)
	if !ok || !q.IsStream() {
		return nil, false
	}
	return q, true
}

func (c *conn) exchangeCommandVersions(corr uint32, r *reader) {
	n := r.count()
	for i := 0; i < n && !r.bad; i++ {
		k, _, maxV := r.u16(), r.u16(), r.u16()
		if k == cmdDeliver && maxV >= 2 {
			c.mu.Lock()
			c.deliverV2 = true
			c.mu.Unlock()
		}
	}
	w := reply(cmdExchangeCommandVersions, corr)
	w.u16(codeOK)
	w.u32(uint32(len(commandVersions)))
	for _, v := range commandVersions {
		w.u16(v[0])
		w.u16(v[1])
		w.u16(v[2])
	}
	c.send(w.bytesOut())
}

// watch sends a MetadataUpdate when a stream the connection uses goes away
// (deleted, or the broker stopping), dropping its publishers and
// subscriptions.
func (c *conn) watch(name string, log *store.StreamLog) {
	c.mu.Lock()
	if c.watched[log] {
		c.mu.Unlock()
		return
	}
	c.watched[log] = true
	c.mu.Unlock()
	go func() {
		select {
		case <-log.Closed():
		case <-c.done:
			return
		}
		c.mu.Lock()
		delete(c.watched, log)
		used := false
		for id, p := range c.publishers {
			if p.q.StreamLog() == log {
				delete(c.publishers, id)
				used = true
			}
		}
		var gone []*subscription
		for id, s := range c.subs {
			if s.log == log {
				delete(c.subs, id)
				gone = append(gone, s)
			}
		}
		c.mu.Unlock()
		for _, s := range gone {
			c.removeSubscription(s)
		}
		if used || len(gone) > 0 {
			w := newFrame(cmdMetadataUpdate, 1)
			w.u16(codeStreamNotAvailable)
			w.str(name)
			c.send(w.bytesOut())
		}
	}()
}

// stringTable converts the client's properties to the table the management
// API shows.
func stringTable(m map[string]string) model.Table {
	t := make(model.Table, len(m))
	for k, v := range m {
		t[k] = v
	}
	return t
}
