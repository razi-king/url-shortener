// Package idgen turns a sequential counter into short codes that LOOK random
// but can never collide.
//
// THE PROBLEM. Options for creating codes:
//   - random 7 characters: must check the database for a collision every time,
//     and collisions grow with the birthday paradox (see Project 2's PNRs)
//   - hash of the URL (MD5 → first 7 chars): same URL always the same code
//     (sometimes wanted), but truncated hashes collide too
//   - a COUNTER (1, 2, 3...) in base 62: never collides, but codes are
//     guessable ("aaab" exists, so try "aaac") and leak how many links exist
//
// THE TRICK: take the counter, then apply a BIJECTION (a one-to-one shuffle)
// of the range [0, 62^7). Different inputs always give different outputs, so
// codes stay collision-free, but consecutive counters land far apart.
//
//	scramble(n) = (n × A + B) mod M        with M = 62^7 and gcd(A, M) = 1
//
// Because A shares no factor with M, multiplying by A just permutes the
// numbers 0..M-1 (no two land on the same value). The inverse uses the
// MODULAR INVERSE of A: unscramble(c) = (c − B) × A⁻¹ mod M.
//
// This is obfuscation, NOT security: someone with many codes could work out
// A and B. For unguessable secrets use crypto/rand, as Project 2 did.
package idgen

import (
	"errors"
	"math/big"

	"github.com/razi-king/url-shortener/internal/base62"
)

// Width is the code length. 62^7 ≈ 3.52 × 10^12 codes.
const Width = 7

// M is the size of the code space.
const M uint64 = 3_521_614_606_208 // 62^7

// Scrambler holds the permutation constants.
type Scrambler struct {
	a, b, aInv uint64
}

// ErrExhausted means the counter passed the end of the 7-character space.
var ErrExhausted = errors.New("code space exhausted")

// New builds a scrambler. a must be coprime with 62^7 (i.e. odd and not a
// multiple of 31, the prime factors of 62 being 2 and 31).
func New(a, b uint64) (*Scrambler, error) {
	A := new(big.Int).SetUint64(a % M)
	inv := new(big.Int).ModInverse(A, new(big.Int).SetUint64(M)) // extended Euclid under the hood
	if inv == nil {
		return nil, errors.New("multiplier must be coprime with 62^7")
	}
	return &Scrambler{a: a % M, b: b % M, aInv: inv.Uint64()}, nil
}

// Default uses fixed constants so codes are stable across restarts.
func Default() *Scrambler {
	s, _ := New(1_580_030_173, 948_721_331_207) // 1580030173 is prime: coprime with 2 and 31
	return s
}

// mulmod computes (x × y) mod M without overflow. x, y < M ≈ 2^42, so the
// product can reach 2^84 > 2^64: we use 128-bit arithmetic via math/big.
// (math/bits.Mul64 + bits.Rem64 would be faster; big is clearer to read.)
func mulmod(x, y uint64) uint64 {
	p := new(big.Int).Mul(new(big.Int).SetUint64(x), new(big.Int).SetUint64(y))
	return p.Mod(p, new(big.Int).SetUint64(M)).Uint64()
}

// Code turns counter value n (0 ≤ n < M) into a 7-character code.
func (s *Scrambler) Code(n uint64) (string, error) {
	if n >= M {
		return "", ErrExhausted
	}
	return base62.Encode((mulmod(n, s.a)+s.b)%M, Width), nil
}

// Counter recovers the counter value from a code (proves it is a bijection).
func (s *Scrambler) Counter(code string) (uint64, error) {
	c, err := base62.Decode(code)
	if err != nil || c >= M {
		return 0, base62.ErrInvalid
	}
	return mulmod((c+M-s.b)%M, s.aInv), nil
}
