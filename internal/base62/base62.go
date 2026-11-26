// Package base62 converts numbers to short strings using 0-9, a-z, A-Z.
//
// WHY BASE 62? A URL path may safely contain letters and digits without
// escaping: 10 + 26 + 26 = 62 symbols. Every character carries log2(62) ≈
// 5.95 bits, so 7 characters can represent 62^7 ≈ 3.5 TRILLION different
// links. Decimal would need 13 digits for the same range; hex 11.
//
// It works exactly like writing a number in base 10, just with 62 digits:
// repeatedly divide by 62 and keep the remainders.
package base62

import "errors"

const alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

// index maps a character back to its value. An ARRAY indexed by the byte is
// a perfect lookup table: O(1), no hashing (-1 = not a base62 character).
var index = func() [256]int8 {
	var t [256]int8
	for i := range t {
		t[i] = -1
	}
	for i := 0; i < len(alphabet); i++ {
		t[alphabet[i]] = int8(i)
	}
	return t
}()

// Encode returns n in base 62, left-padded with '0' to at least `width` characters.
// O(log₆₂ n) divisions.
func Encode(n uint64, width int) string {
	var buf [11]byte // 62^11 > 2^64: enough for any uint64
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = alphabet[n%62] // least significant digit first, written right to left
		n /= 62
	}
	for len(buf)-i < width {
		i--
		buf[i] = '0'
	}
	return string(buf[i:])
}

// ErrInvalid is returned for characters outside the alphabet or overflow.
var ErrInvalid = errors.New("invalid base62 string")

// Decode is the inverse of Encode (Horner's method: n = n×62 + digit).
func Decode(s string) (uint64, error) {
	if s == "" || len(s) > 11 {
		return 0, ErrInvalid
	}
	var n uint64
	for i := 0; i < len(s); i++ {
		d := index[s[i]]
		if d < 0 {
			return 0, ErrInvalid
		}
		next := n*62 + uint64(d)
		if next < n { // wrapped around: the number does not fit in 64 bits
			return 0, ErrInvalid
		}
		n = next
	}
	return n, nil
}
