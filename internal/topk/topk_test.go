package topk

import (
	"reflect"
	"testing"
)

func TestTop(t *testing.T) {
	counts := map[string]int64{"google": 50, "twitter": 30, "direct": 80, "linkedin": 30, "bing": 2}
	got := Top(counts, 3)
	want := []Item{{"direct", 80}, {"google", 50}, {"linkedin", 30}} // tie 30: alphabetical
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v", got)
	}
	if len(Top(counts, 10)) != 5 || len(Top(nil, 3)) != 0 {
		t.Fatal("k larger than n, or empty input")
	}
}
