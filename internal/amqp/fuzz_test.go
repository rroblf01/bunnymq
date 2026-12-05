package amqp

import (
	"bufio"
	"bytes"
	"testing"
)

func FuzzDecode(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{0x01, 0x00, 0x00, 0x00})
	f.Add([]byte("hello"))
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(data)
		_ = r.Table()
		_ = r.LongStr()
		_ = r.U64()
		_ = r.Err()
	})
}

func FuzzReadFrame(f *testing.F) {
	f.Add(EncodeFrame(FrameHeartbeat, 0, nil))
	f.Add(EncodeFrame(FrameMethod, 1, EncodeMethod(ClassConnection, ConnectionStart, nil)))
	f.Fuzz(func(t *testing.T, data []byte) {
		br := bufio.NewReader(bytes.NewReader(data))
		_, _ = ReadFrame(br, 131072)
	})
}
