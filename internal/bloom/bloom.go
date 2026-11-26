// Package bloom is a Bloom filter: a tiny structure that answers
// "have I DEFINITELY NOT seen this?" without storing the items.
//
// HOW IT WORKS. An array of m bits, all 0. To add an item, hash it k
// different ways and set those k bits to 1. To check an item, look at its k
// bits: if ANY is 0 the item was never added (certain). If all are 1 it was
// PROBABLY added: other items may have set those bits ("false positive").
// There are never false negatives.
//
// WHY HERE? Bots request random short codes all day. Each unknown code would
// cost a Redis lookup and then a database query (cache misses, since it is
// not in the cache): "cache penetration". The filter knows every existing
// code in ~1.2 MB per million links and rejects most unknown codes in
// nanoseconds, before touching Redis or Postgres.
//
// SIZING (standard formulas): for n items and false-positive rate p,
//
//	m = −n·ln(p) / (ln 2)²      bits
//	k = (m/n)·ln 2              hash functions
//
// 1,000,000 links at p = 1% → m ≈ 9.6 million bits (1.2 MB), k = 7.
package bloom

import (
	"hash/fnv"
	"math"
	"sync"
)

// Filter is safe for concurrent use.
type Filter struct {
	mu   sync.RWMutex // many readers (redirects) at once; writers (new links) take turns
	bits []uint64     // m bits packed 64 per word
	m    uint64
	k    uint64
}

// New sizes a filter for n items at false-positive rate p.
func New(n int, p float64) *Filter {
	m := uint64(math.Ceil(-float64(n) * math.Log(p) / (math.Ln2 * math.Ln2)))
	k := uint64(math.Max(1, math.Round(float64(m)/float64(n)*math.Ln2)))
	return &Filter{bits: make([]uint64, (m+63)/64), m: m, k: k}
}

// positions computes the k bit positions with DOUBLE HASHING
// (Kirsch–Mitzenmacher): two hashes h1, h2 give k positions h1 + i·h2.
// Proven to be as good as k independent hash functions, at the cost of one.
func (f *Filter) positions(s string, out []uint64) {
	h := fnv.New64a()
	h.Write([]byte(s))
	sum := h.Sum64()
	h1, h2 := sum&0xffffffff, sum>>32|1 // |1 keeps h2 odd so steps cover the table
	for i := uint64(0); i < f.k; i++ {
		out[i] = (h1 + i*h2) % f.m
	}
}

// Add records s.
func (f *Filter) Add(s string) {
	pos := make([]uint64, f.k)
	f.positions(s, pos)
	f.mu.Lock()
	for _, p := range pos {
		f.bits[p/64] |= 1 << (p % 64) // word p/64, bit p%64
	}
	f.mu.Unlock()
}

// MayContain is false only if s was certainly never added.
func (f *Filter) MayContain(s string) bool {
	pos := make([]uint64, f.k)
	f.positions(s, pos)
	f.mu.RLock()
	defer f.mu.RUnlock()
	for _, p := range pos {
		if f.bits[p/64]&(1<<(p%64)) == 0 {
			return false
		}
	}
	return true
}

// SizeBytes reports memory used by the bit array.
func (f *Filter) SizeBytes() int { return len(f.bits) * 8 }

// K reports the number of hash functions.
func (f *Filter) K() int { return int(f.k) }
