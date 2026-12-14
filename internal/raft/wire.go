package raft

import (
	"encoding/binary"
	"errors"
)

// AppendMessage appends a message's binary encoding to b.
func AppendMessage(b []byte, m Message) []byte {
	b = append(b, byte(m.Type))
	b = appendStr(b, m.From)
	b = appendStr(b, m.To)
	b = binary.AppendUvarint(b, m.Term)
	b = binary.AppendUvarint(b, m.LogTerm)
	b = binary.AppendUvarint(b, m.Index)
	b = binary.AppendUvarint(b, m.Commit)
	b = binary.AppendUvarint(b, m.RejectHint)
	var flags byte
	if m.Reject {
		flags |= 1
	}
	if m.Transfer {
		flags |= 2
	}
	if m.Snapshot != nil {
		flags |= 4
	}
	b = append(b, flags)
	b = binary.AppendUvarint(b, uint64(len(m.Entries)))
	for _, e := range m.Entries {
		b = binary.AppendUvarint(b, e.Index)
		b = binary.AppendUvarint(b, e.Term)
		b = append(b, byte(e.Type))
		b = binary.AppendUvarint(b, uint64(len(e.Data)))
		b = append(b, e.Data...)
	}
	if s := m.Snapshot; s != nil {
		b = binary.AppendUvarint(b, s.Index)
		b = binary.AppendUvarint(b, s.Term)
		mb := s.Membership.Encode()
		b = binary.AppendUvarint(b, uint64(len(mb)))
		b = append(b, mb...)
		b = binary.AppendUvarint(b, uint64(len(s.Data)))
		b = append(b, s.Data...)
	}
	return b
}

func appendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// DecodeMessage parses AppendMessage's output.
func DecodeMessage(b []byte) (Message, error) {
	d := decoder{b: b}
	m := Message{Type: MsgType(d.byte()), From: d.str(), To: d.str(), Term: d.uvarint(), LogTerm: d.uvarint(),
		Index: d.uvarint(), Commit: d.uvarint(), RejectHint: d.uvarint()}
	flags := d.byte()
	m.Reject, m.Transfer = flags&1 != 0, flags&2 != 0
	n := d.uvarint()
	if d.err == nil && n > uint64(len(d.b)) {
		return m, errors.New("raft: corrupt message")
	}
	for ; n > 0 && d.err == nil; n-- {
		m.Entries = append(m.Entries, Entry{Index: d.uvarint(), Term: d.uvarint(), Type: EntryType(d.byte()), Data: d.bytes()})
	}
	if flags&4 != 0 {
		s := &Snapshot{Index: d.uvarint(), Term: d.uvarint()}
		mb := d.bytes()
		s.Data = d.bytes()
		if d.err == nil {
			var err error
			if s.Membership, err = DecodeMembership(mb); err != nil {
				return m, err
			}
		}
		m.Snapshot = s
	}
	if d.err != nil {
		return m, d.err
	}
	if m.Type < MsgApp || m.Type > MsgTimeoutNow {
		return m, errors.New("raft: unknown message type")
	}
	return m, nil
}
