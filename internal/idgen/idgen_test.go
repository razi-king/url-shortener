package idgen

import "testing"

func TestBijection(t *testing.T) {
	s := Default()
	seen := map[string]bool{}
	prev := ""
	for n := uint64(0); n < 200_000; n++ {
		c, err := s.Code(n)
		if err != nil || len(c) != Width {
			t.Fatalf("Code(%d) = %q %v", n, c, err)
		}
		if seen[c] {
			t.Fatalf("collision at %d: %s", n, c)
		}
		seen[c] = true
		if back, _ := s.Counter(c); back != n {
			t.Fatalf("Counter(Code(%d)) = %d", n, back)
		}
		if n > 0 && c[:4] == prev[:4] {
			t.Fatalf("consecutive codes look alike: %s, %s", prev, c)
		}
		prev = c
	}
	if _, err := s.Code(M); err != ErrExhausted {
		t.Fatal("must refuse counters past 62^7")
	}
	if _, err := New(62, 0); err == nil {
		t.Fatal("62 is not coprime with 62^7")
	}
}
