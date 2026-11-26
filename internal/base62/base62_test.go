package base62

import "testing"

func TestRoundTrip(t *testing.T) {
	for _, n := range []uint64{0, 1, 61, 62, 3843, 3844, 56800235583, 1<<63 + 12345} {
		s := Encode(n, 7)
		if got, err := Decode(s); err != nil || got != n {
			t.Fatalf("%d → %q → %d (%v)", n, s, got, err)
		}
	}
	if Encode(61, 1) != "Z" || Encode(62, 1) != "10" || Encode(0, 3) != "000" {
		t.Fatal("digits are wrong")
	}
	for _, bad := range []string{"", "ab-c", "zzzzzzzzzzzz"} {
		if _, err := Decode(bad); err == nil {
			t.Errorf("Decode(%q) should fail", bad)
		}
	}
}
