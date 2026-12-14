package broker

import (
	"fmt"
	"testing"
)

// Expected values come from erlang:phash2 and rand on RabbitMQ 4.3.8's
// Erlang/OTP 27 (rabbitmqctl eval).
func TestPhash2MatchesErlang(t *testing.T) {
	alphabet := []byte("abcdefghijklmnopqrstuvwxyz")
	bins := []uint32{13708901, 112802447, 127597802, 98228475, 132321803, 101564595, 73218198,
		60600463, 72227102, 74573224, 53651200, 96993671, 15432855, 11441572, 42455153,
		122558135, 1713436, 60072641, 6881047, 93123133, 61744652, 63154307, 71530374,
		103130300, 73490061, 80875862, 21348335}
	for n, want := range bins {
		if got := phash2Binary(alphabet[:n]); got != want {
			t.Errorf("phash2(<<%q>>) = %d, want %d", alphabet[:n], got, want)
		}
	}
	if got := phash2Binary([]byte("key-0")); got != 91985521 {
		t.Errorf("phash2(<<\"key-0\">>) = %d", got)
	}
	ints := map[int64]uint32{0: 88723725, 1: 2614250, -1: 44071773, 5: 5878562, -5: 115015680,
		134217727: 112602999, 134217728: 12354923, 1700000000: 87554416, -1700000000: 78797514,
		99999999999: 4309440}
	for v, want := range ints {
		if got := phash2Int(v); got != want {
			t.Errorf("phash2(%d) = %d, want %d", v, got, want)
		}
	}
	lists := []struct {
		list []string
		want uint32
	}{
		{[]string{"rk"}, 30879347}, {[]string{"a", "b"}, 3094894}, {[]string{""}, 38220213},
		{nil, 113427502}, {[]string{"key-1"}, 57358350}, {[]string{"order.created", "cc1"}, 14026755},
	}
	for _, c := range lists {
		var bs [][]byte
		for _, s := range c.list {
			bs = append(bs, []byte(s))
		}
		if got := phash2BinaryList(bs); got != c.want {
			t.Errorf("phash2(%q) = %d, want %d", c.list, got, c.want)
		}
	}
}

func TestExs1024MatchesErlang(t *testing.T) {
	want := map[int64][]float64{
		0:         {0.2942322177448042, 0.9893093436811865, 0.32632696091752267},
		1:         {0.35999833001572473, 0.921588541205717, 0.1871821462291496},
		91985521:  {0.8445552614745683, 0.7667639171599795, 0.9837956885492714},
		134217727: {0.4039370416875439, 0.49694845280790284, 0.5051433358641221},
	}
	for k, floats := range want {
		s := seedExs1024(k)
		for i, w := range floats {
			if got := s.uniform(); got != w {
				t.Errorf("seed %d, value %d: %v, want %v", k, i, got, w)
			}
		}
	}
	// More than 16 draws wraps the state list around.
	s := seedExs1024(7)
	for i := 0; i < 40; i++ {
		if v := s.uniform(); v < 0 || v >= 1 {
			t.Fatalf("draw %d out of range: %v", i, v)
		}
	}
}

func TestJumpHashMatchesErlang(t *testing.T) {
	want := []int{6, 1, 5, 6, 6, 6, 3, 5, 3, 0, 0, 4, 0, 2, 2, 2, 4, 0, 6, 4}
	for i, w := range want {
		key := int64(phash2Binary([]byte(fmt.Sprintf("key-%d", i))))
		if got := jumpHash(key, 7); got != w {
			t.Errorf("key-%d: bucket %d, want %d", i, got, w)
		}
	}
	for k, w := range map[int64]int{0: 807, 1: 856, 2: 730, 3: 504, 45914356: 491} {
		if got := jumpHash(k, 1000); got != w {
			t.Errorf("jump(%d, 1000) = %d, want %d", k, got, w)
		}
	}
}
