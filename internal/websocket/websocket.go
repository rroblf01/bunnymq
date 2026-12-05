// Package websocket implements a minimal RFC 6455 server for STOMP and MQTT.
package websocket

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// Conn is a WebSocket connection that implements net.Conn.
type Conn struct {
	conn net.Conn
	br   *bufio.Reader

	writeMu sync.Mutex
	closed  bool

	fragOpcode byte
	fragBuf    []byte
	readBuf    []byte
}

// Upgrade performs the WebSocket handshake and hijacks the HTTP connection.
func Upgrade(w http.ResponseWriter, r *http.Request, subprotocols []string) (*Conn, error) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") ||
		!strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		http.Error(w, "expected websocket upgrade", http.StatusBadRequest)
		return nil, errors.New("websocket: not an upgrade request")
	}
	if r.Header.Get("Sec-WebSocket-Version") != "13" {
		http.Error(w, "unsupported websocket version", http.StatusUpgradeRequired)
		return nil, errors.New("websocket: unsupported version")
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		http.Error(w, "missing websocket key", http.StatusBadRequest)
		return nil, errors.New("websocket: missing key")
	}
	h := sha1.Sum([]byte(key + guid))
	accept := base64.StdEncoding.EncodeToString(h[:])

	selected := ""
	requested := r.Header.Get("Sec-WebSocket-Protocol")
	if requested != "" {
		parts := strings.Split(requested, ",")
		for _, p := range parts {
			p = strings.TrimSpace(p)
			for _, allowed := range subprotocols {
				if p == allowed {
					selected = p
					break
				}
			}
			if selected != "" {
				break
			}
		}
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "websocket: hijacking unsupported", http.StatusInternalServerError)
		return nil, errors.New("websocket: hijacking unsupported")
	}
	nc, brw, err := hj.Hijack()
	if err != nil {
		return nil, err
	}
	var b strings.Builder
	b.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	b.WriteString("Upgrade: websocket\r\n")
	b.WriteString("Connection: Upgrade\r\n")
	b.WriteString("Sec-WebSocket-Accept: " + accept + "\r\n")
	if selected != "" {
		b.WriteString("Sec-WebSocket-Protocol: " + selected + "\r\n")
	}
	b.WriteString("\r\n")
	if _, err := nc.Write([]byte(b.String())); err != nil {
		nc.Close()
		return nil, err
	}
	return &Conn{conn: nc, br: brw.Reader}, nil
}

func (c *Conn) Read(p []byte) (int, error) {
	for len(c.readBuf) == 0 {
		op, payload, err := c.readMessage()
		if err != nil {
			return 0, err
		}
		switch op {
		case 0x1, 0x2:
			c.readBuf = payload
		case 0x8:
			_ = c.writeFrame(0x8, payload)
			return 0, io.EOF
		case 0x9:
			_ = c.writeFrame(0xA, payload)
		case 0xA:
			// pong
		default:
			return 0, fmt.Errorf("websocket: unsupported opcode %d", op)
		}
	}
	n := copy(p, c.readBuf)
	c.readBuf = c.readBuf[n:]
	return n, nil
}

func (c *Conn) readMessage() (byte, []byte, error) {
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
			return 0, nil, err
		}
		fin := hdr[0]&0x80 != 0
		op := hdr[0] & 0x0f
		masked := hdr[1]&0x80 != 0
		length := uint64(hdr[1] & 0x7f)
		switch length {
		case 126:
			var b [2]byte
			if _, err := io.ReadFull(c.br, b[:]); err != nil {
				return 0, nil, err
			}
			length = uint64(binary.BigEndian.Uint16(b[:]))
		case 127:
			var b [8]byte
			if _, err := io.ReadFull(c.br, b[:]); err != nil {
				return 0, nil, err
			}
			length = binary.BigEndian.Uint64(b[:])
		}
		if length > 64<<20 {
			return 0, nil, errors.New("websocket: message too large")
		}
		var mask [4]byte
		if masked {
			if _, err := io.ReadFull(c.br, mask[:]); err != nil {
				return 0, nil, err
			}
		}
		payload := make([]byte, int(length))
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return 0, nil, err
		}
		if masked {
			for i := range payload {
				payload[i] ^= mask[i%4]
			}
		}
		if op >= 0x8 {
			// Control frames may be interleaved with fragments.
			return op, payload, nil
		}
		if op != 0 {
			c.fragOpcode = op
			c.fragBuf = nil
		}
		c.fragBuf = append(c.fragBuf, payload...)
		if fin {
			op = c.fragOpcode
			out := c.fragBuf
			c.fragBuf = nil
			return op, out, nil
		}
	}
}

func (c *Conn) Write(p []byte) (int, error) {
	if err := c.writeFrame(0x2, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *Conn) writeFrame(op byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed {
		return errors.New("websocket: closed")
	}
	var hdr [10]byte
	hdr[0] = 0x80 | op
	n := 2
	switch {
	case len(payload) < 126:
		hdr[1] = byte(len(payload))
	case len(payload) <= 65535:
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(len(payload)))
		n = 4
	default:
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(len(payload)))
		n = 10
	}
	if _, err := c.conn.Write(hdr[:n]); err != nil {
		return err
	}
	_, err := c.conn.Write(payload)
	return err
}

func (c *Conn) Close() error {
	c.writeMu.Lock()
	if !c.closed {
		c.closed = true
		_ = c.writeFrameLocked(0x8, nil)
	}
	c.writeMu.Unlock()
	return c.conn.Close()
}

func (c *Conn) writeFrameLocked(op byte, payload []byte) error {
	var hdr [2]byte
	hdr[0] = 0x80 | op
	hdr[1] = byte(len(payload))
	_, _ = c.conn.Write(hdr[:])
	_, err := c.conn.Write(payload)
	return err
}

func (c *Conn) LocalAddr() net.Addr                { return c.conn.LocalAddr() }
func (c *Conn) RemoteAddr() net.Addr               { return c.conn.RemoteAddr() }
func (c *Conn) SetDeadline(t time.Time) error      { return c.conn.SetDeadline(t) }
func (c *Conn) SetReadDeadline(t time.Time) error  { return c.conn.SetReadDeadline(t) }
func (c *Conn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }
