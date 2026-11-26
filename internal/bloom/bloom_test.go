package bloom

import (
	"fmt"
	"testing"
)

func TestNoFalseNegativesAndFalsePositiveRate(t *testing.T) {
	const n = 100_000
	f := New(n, 0.01)
	for i := 0; i < n; i++ {
		f.Add(fmt.Sprintf("in-%d", i))
	}
	for i := 0; i < n; i++ {
		if !f.MayContain(fmt.Sprintf("in-%d", i)) {
			t.Fatal("false negative: impossible for a Bloom filter")
		}
	}
	fp := 0
	for i := 0; i < n; i++ {
		if f.MayContain(fmt.Sprintf("out-%d", i)) {
			fp++
		}
	}
	rate := float64(fp) / n
	t.Logf("false-positive rate %.3f%% with %d KB and k=%d", rate*100, f.SizeBytes()/1024, f.K())
	if rate > 0.02 {
		t.Fatalf("false-positive rate %.3f too high for a 1%% filter", rate)
	}
}
