package store

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Releases up to 1.x kept each durable queue in a single append-only file,
// queues/<hash>.log, with separate acknowledgement records. readLegacyLog
// returns the live entries of such a file so it can be migrated.
const legacyMagic = 0x424D5131 // "BMQ1"

func readLegacyLog(path string) ([]model.Entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 64<<10)
	var ordered []model.Entry
	acked := make(map[uint64]bool)
	for {
		var hdr [12]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			break
		}
		if binary.BigEndian.Uint32(hdr[0:4]) != legacyMagic {
			break
		}
		length := binary.BigEndian.Uint32(hdr[4:8])
		if length > maxRecordLen || length == 0 {
			break
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(br, payload); err != nil {
			break
		}
		if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(hdr[8:12]) {
			break
		}
		switch payload[0] {
		case 'M':
			if e, ok := decodeMessage(payload); ok {
				ordered = append(ordered, e)
			}
		case 'A':
			if len(payload) >= 9 {
				acked[binary.BigEndian.Uint64(payload[1:9])] = true
			}
		}
	}
	live := ordered[:0]
	for _, e := range ordered {
		if !acked[e.ID] {
			live = append(live, e)
		}
	}
	return live, nil
}
