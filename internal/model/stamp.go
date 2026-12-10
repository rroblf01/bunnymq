package model

import "time"

// Stamp is a point in time as Unix nanoseconds, 0 meaning none. Entries keep
// their enqueue and expiry times as stamps: 8 bytes each instead of the 24
// of a time.Time, which matters with millions of queued messages.
type Stamp int64

// StampOf converts a time; the zero time becomes the zero stamp.
func StampOf(t time.Time) Stamp {
	if t.IsZero() {
		return 0
	}
	return Stamp(t.UnixNano())
}

// IsZero reports whether the stamp is unset.
func (s Stamp) IsZero() bool { return s == 0 }

// Time converts the stamp back; the zero stamp becomes the zero time.
func (s Stamp) Time() time.Time {
	if s == 0 {
		return time.Time{}
	}
	return time.Unix(0, int64(s))
}

// Add returns the stamp moved by d.
func (s Stamp) Add(d time.Duration) Stamp { return s + Stamp(d) }

// Before, After and Equal compare two stamps.
func (s Stamp) Before(u Stamp) bool { return s < u }
func (s Stamp) After(u Stamp) bool  { return s > u }
func (s Stamp) Equal(u Stamp) bool  { return s == u }
