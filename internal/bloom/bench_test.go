package bloom

import (
	"fmt"
	"runtime"
	"testing"
)

// BenchmarkMembership compares the Bloom filter with an exact Go map holding
// the same 1,000,000 codes: speed per lookup and memory used.
func BenchmarkMembership(b *testing.B) {
	const n = 1_000_000
	codes := make([]string, n)
	for i := range codes {
		codes[i] = fmt.Sprintf("c%06d", i)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	set := make(map[string]struct{}, n)
	for _, c := range codes {
		set[c] = struct{}{}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	f := New(n, 0.01)
	for _, c := range codes {
		f.Add(c)
	}
	b.Logf("map: ~%d MB (plus the strings themselves)   bloom: %.1f MB", (after.HeapAlloc-before.HeapAlloc)>>20, float64(f.SizeBytes())/(1<<20))
	b.Run("bloom", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			f.MayContain("unknown!")
		}
	})
	b.Run("map", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = set["unknown!"]
		}
	})
	runtime.KeepAlive(set)
}
