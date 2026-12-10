package transport

import (
	"net"
	"sync/atomic"

	"github.com/rroblf01/bunnymq/internal/broker"
)

// countingListener wraps accepted sockets so the management API can report
// recv_oct/send_oct and recv_cnt/send_cnt per connection, like RabbitMQ,
// which counts what goes over the socket (TLS records included).
type countingListener struct{ net.Listener }

func (l countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &countingConn{Conn: c}, nil
}

type countingConn struct {
	net.Conn
	recvOct, sendOct, recvCnt, sendCnt atomic.Uint64
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.recvOct.Add(uint64(n))
		c.recvCnt.Add(1)
	}
	return n, err
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.sendOct.Add(uint64(n))
		c.sendCnt.Add(1)
	}
	return n, err
}

// IOStats implements broker.IOCounter.
func (c *countingConn) IOStats() broker.IOStats {
	return broker.IOStats{
		RecvOct: c.recvOct.Load(), SendOct: c.sendOct.Load(),
		RecvCnt: c.recvCnt.Load(), SendCnt: c.sendCnt.Load(),
	}
}
