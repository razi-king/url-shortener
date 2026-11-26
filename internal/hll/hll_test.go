package hll

import (
	"fmt"
	"math"
	"testing"
)

func TestEstimateAccuracyAndMerge(t *testing.T) {
	for _, n := range []int{10, 1_000, 100_000} {
		s := &Sketch{}
		for i := 0; i < n; i++ {
			s.Add(fmt.Sprintf("visitor-%d", i))
			s.Add(fmt.Sprintf("visitor-%d", i)) // duplicates must not count
		}
		got := float64(s.Count())
		errPct := math.Abs(got-float64(n)) / float64(n) * 100
		t.Logf("n=%d estimate=%.0f error=%.2f%% (memory %d bytes)", n, got, errPct, len(s.Bytes()))
		if errPct > 10 {
			t.Fatalf("n=%d: estimate %.0f is %.1f%% off", n, got, errPct)
		}
	}
	a, b := &Sketch{}, &Sketch{}
	for i := 0; i < 5000; i++ {
		a.Add(fmt.Sprint(i))        // day 1: 0..4999
		b.Add(fmt.Sprint(i + 2500)) // day 2: 2500..7499 (half overlap)
	}
	a.Merge(b)
	if c := a.Count(); c < 7000 || c > 8000 {
		t.Fatalf("merged count %d, want about 7500 (overlap not double counted)", c)
	}
	if FromBytes(a.Bytes()).Count() != a.Count() {
		t.Fatal("serialisation round trip")
	}
}
