// Package hll is a HyperLogLog: it estimates how many DISTINCT items it has
// seen (unique visitors) using a fixed, tiny amount of memory.
//
// THE PROBLEM. Exact unique counting needs to remember every visitor: a
// million visitors × 16-byte ids = 16 MB per link. HyperLogLog uses 1 KB per
// link (with p = 10) at about ±3% error, however many visitors there are.
//
// THE INTUITION. Hash each visitor id to random-looking bits. In random bits,
// a run of 1 leading zero happens half the time, 2 leading zeros a quarter of
// the time, k leading zeros 1 time in 2^k. So if the longest run you have
// ever seen is 10 zeros, you have probably seen about 2^10 ≈ 1,000 distinct
// values. One such estimate is very noisy, so HLL splits values into 2^p
// "registers" by their first p bits, keeps the longest run per register, and
// combines the registers with a harmonic mean (which damps outliers).
//
// BONUS: two sketches MERGE by taking the max of each register. Counts from
// different days, or different servers, combine without double counting.
// Redis has this built in (PFADD / PFCOUNT / PFMERGE); writing it once shows
// how it works.
package hll

import (
	"hash/fnv"
	"math"
	"math/bits"
)

// P is the precision: 2^10 = 1024 registers, standard error ≈ 1.04/√1024 ≈ 3.25%.
const P = 10

const m = 1 << P

// Sketch holds one register (max run of leading zeros + 1) per bucket.
type Sketch struct{ Reg [m]uint8 }

// hash64 mixes the FNV-1a hash with a final avalanche step (from
// SplitMix64), because HLL needs every output bit to look random and plain
// FNV is weak in its high bits for short, similar strings.
func hash64(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	x := h.Sum64()
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}

// Add records one item. O(1).
func (s *Sketch) Add(item string) {
	x := hash64(item)
	idx := x >> (64 - P)    // first P bits choose the register
	rest := x<<P | 1<<(P-1) // remaining bits (a guard bit stops an all-zero run overflowing)
	rank := uint8(bits.LeadingZeros64(rest)) + 1
	if rank > s.Reg[idx] {
		s.Reg[idx] = rank
	}
}

// Merge folds another sketch in (register-wise max).
func (s *Sketch) Merge(o *Sketch) {
	for i := range s.Reg {
		s.Reg[i] = max(s.Reg[i], o.Reg[i])
	}
}

// Count estimates the number of distinct items added.
func (s *Sketch) Count() uint64 {
	alpha := 0.7213 / (1 + 1.079/float64(m)) // bias correction constant from the HLL paper
	sum, zeros := 0.0, 0
	for _, r := range s.Reg {
		sum += math.Pow(2, -float64(r)) // harmonic mean of 2^register
		if r == 0 {
			zeros++
		}
	}
	est := alpha * m * m / sum
	// SMALL-RANGE CORRECTION: with few items many registers are still 0 and
	// the formula overestimates; "linear counting" is accurate there.
	if est <= 2.5*m && zeros > 0 {
		est = m * math.Log(float64(m)/float64(zeros))
	}
	return uint64(est + 0.5)
}

// Bytes / FromBytes serialise the registers (for storing in a database).
func (s *Sketch) Bytes() []byte { return append([]byte(nil), s.Reg[:]...) }

func FromBytes(b []byte) *Sketch {
	s := &Sketch{}
	copy(s.Reg[:], b)
	return s
}
