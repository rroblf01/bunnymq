package broker

import "math"

// RabbitMQ's hashing exchanges route with Erlang's erlang:phash2/1 and,
// for x-consistent-hash, the rand module's exs1024 generator. They are
// reimplemented here bit for bit, so a message is routed to the same queue
// as on RabbitMQ. Ported from OTP 27 (erl_term_hashing.c and rand.erl,
// Apache License 2.0, Ericsson AB).

const (
	hconst    uint32 = 0x9e3779b9 // the golden ratio
	hconst2   uint32 = 0x3c6ef372
	hconst10  uint32 = 0x2e2ac13a
	hconst11  uint32 = 0xcc623af3
	hconst13  uint32 = 0x08d12e65
	nilHash   uint32 = 3468870702 // the hash of [] on its own
	nilDef    uint32 = 0x2        // NIL_DEF: the type number of [] in make_hash2
	phashMask        = 1<<27 - 1  // erlang:phash2/1 returns 27 bits
)

// Masked erlang:phash2/1 values of the atoms header values can become.
const (
	phashUndefined = 45914356
	phashTrue      = 506293
	phashFalse     = 7111573
)

// mix is Bob Jenkins' MIX macro.
func mix(a, b, c uint32) (uint32, uint32, uint32) {
	a -= b
	a -= c
	a ^= c >> 13
	b -= c
	b -= a
	b ^= a << 8
	c -= a
	c -= b
	c ^= b >> 13
	a -= b
	a -= c
	a ^= c >> 12
	b -= c
	b -= a
	b ^= a << 16
	c -= a
	c -= b
	c ^= b >> 5
	a -= b
	a -= c
	a ^= c >> 3
	b -= c
	b -= a
	b ^= a << 10
	c -= a
	c -= b
	c ^= b >> 15
	return a, b, c
}

func le32(k []byte) uint32 {
	return uint32(k[0]) | uint32(k[1])<<8 | uint32(k[2])<<16 | uint32(k[3])<<24
}

// blockHash is erl_term_hashing.c's block_hash.
func blockHash(k []byte, initval uint32) uint32 {
	a, b, c := hconst, hconst, initval
	n := len(k)
	for len(k) >= 12 {
		a += le32(k)
		b += le32(k[4:])
		c += le32(k[8:])
		a, b, c = mix(a, b, c)
		k = k[12:]
	}
	c += uint32(n)
	// The first byte of c is reserved for the length.
	for i := len(k) - 1; i >= 0; i-- {
		switch {
		case i >= 8:
			c += uint32(k[i]) << (8 * (i - 7))
		case i >= 4:
			b += uint32(k[i]) << (8 * (i - 4))
		default:
			a += uint32(k[i]) << (8 * i)
		}
	}
	_, _, c = mix(a, b, c)
	return c
}

// uint32Hash2 is the UINT32_HASH_2 macro: it mixes two words into hash.
func uint32Hash2(x, y, aconst, hash uint32) uint32 {
	_, _, hash = mix(aconst+x, aconst+y, hash)
	return hash
}

// hash2Binary hashes a byte-aligned binary on top of hash.
func hash2Binary(b []byte, hash uint32) uint32 {
	con := hconst13 + hash
	if len(b) == 0 {
		return con
	}
	return blockHash(b, con)
}

// phash2Binary is erlang:phash2(Binary).
func phash2Binary(b []byte) uint32 { return hash2Binary(b, 0) & phashMask }

// phash2Int is erlang:phash2(Integer) for integers of up to 60 bits.
func phash2Int(v int64) uint32 {
	var hash uint32
	if v >= -(1<<27) && v < 1<<27 {
		y := int32(v)
		if y < 0 {
			hash = uint32Hash2(uint32(-y), 0, hconst, hash)
		}
		hash = uint32Hash2(uint32(y), 0, hconst, hash)
	} else {
		con, t := hconst11, uint64(v)
		if v < 0 {
			con, t = hconst10, uint64(-v)
		}
		hash = uint32Hash2(uint32(t), uint32(t>>32), con, hash)
	}
	return hash & phashMask
}

// phash2BinaryList is erlang:phash2([Binary, ...]).
func phash2BinaryList(list [][]byte) uint32 {
	var hash uint32
	for _, b := range list {
		hash = hash2Binary(b, hash)
	}
	if hash == 0 {
		hash = nilHash
	} else {
		hash = uint32Hash2(nilDef, 0, hconst2, hash)
	}
	return hash & phashMask
}

// exs1024 is the rand module's exs1024 generator, kept as its two lists.
type exs1024 struct{ l, rl []uint64 }

func mask(bits uint, x uint64) uint64 { return x & (1<<bits - 1) }

// seedExs1024 is rand:seed_s(exs1024, {K, K, K}).
func seedExs1024(k int64) *exs1024 {
	a := uint64(k)
	b1 := mask(21, (mask(21, a)+1)*2097131)
	b2 := mask(21, (mask(21, a)+1)*2097133)
	b3 := mask(21, (mask(21, a)+1)*2097143)
	r := b1<<43 | b2<<22 | b3<<1 | 1
	l := make([]uint64, 16)
	for i := 15; i >= 0; i-- { // exs1024_gen1024 prepends
		r1 := r ^ r>>12
		r2 := r1 ^ mask(39, r1)<<25
		r3 := r2 ^ r2>>27
		l[i] = r3 * 2685821657736338717
		r = r3
	}
	return &exs1024{l: l}
}

func (s *exs1024) next() uint64 {
	if len(s.l) == 1 {
		nl := make([]uint64, 0, 1+len(s.rl))
		nl = append(nl, s.l[0])
		for i := len(s.rl) - 1; i >= 0; i-- {
			nl = append(nl, s.rl[i])
		}
		s.l, s.rl = nl, nil
	}
	s0, s1 := s.l[0], s.l[1]
	s11 := s1 ^ mask(33, s1)<<31
	s12 := s11 ^ s11>>11
	s01 := s0 ^ s0>>30
	ns1 := s01 ^ s12
	s.l = append([]uint64{ns1}, s.l[2:]...)
	s.rl = append([]uint64{s0}, s.rl...)
	return ns1 * 1181783497276652981
}

// uniform is rand:uniform_s/1 for exs1024: V / 2^64.
func (s *exs1024) uniform() float64 { return float64(s.next()) / (1 << 64) }

// jumpHash is the consistent hash exchange's jump_consistent_hash for an
// integer key.
func jumpHash(key int64, buckets int) int {
	if buckets == 1 {
		return 0
	}
	s := seedExs1024(key)
	b, j := -1, 0
	for j < buckets {
		b = j
		v := math.Trunc(float64(b+1) / s.uniform())
		if v >= float64(buckets) {
			break
		}
		j = int(v)
	}
	return b
}
