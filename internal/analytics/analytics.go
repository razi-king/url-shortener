// Package analytics turns click events into per-link statistics.
package analytics

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/razi-king/url-shortener/internal/events"
	"github.com/razi-king/url-shortener/internal/hll"
	"github.com/razi-king/url-shortener/internal/topk"
)

// Batch is clicks PRE-AGGREGATED in memory before touching the database.
//
// MICRO-BATCHING: 500 clicks on 20 links become ~20 daily rows, ~40
// referrer rows and 20 sketches: about 80 small database writes instead of
// 500. The database sees a few writes per second however viral a link gets.
type Batch struct {
	Daily     map[string]map[string]int64 // code → "2026-11-27" → clicks
	Referrers map[string]map[string]int64 // code → host → clicks
	Visitors  map[string]*hll.Sketch      // code → unique-visitor sketch
}

// Aggregate builds a Batch from raw clicks. O(n).
func Aggregate(clicks []events.Click) Batch {
	b := Batch{Daily: map[string]map[string]int64{}, Referrers: map[string]map[string]int64{}, Visitors: map[string]*hll.Sketch{}}
	for _, c := range clicks {
		day := c.At.UTC().Format("2006-01-02")
		inc(b.Daily, c.Code, day)
		inc(b.Referrers, c.Code, c.Referrer)
		if b.Visitors[c.Code] == nil {
			b.Visitors[c.Code] = &hll.Sketch{}
		}
		b.Visitors[c.Code].Add(c.VisitorID)
	}
	return b
}

// inc increments a nested counter, creating the inner map on first use (DRY helper).
func inc(m map[string]map[string]int64, outer, inner string) {
	if m[outer] == nil {
		m[outer] = map[string]int64{}
	}
	m[outer][inner]++
}

// DayCount is one point of the daily series.
type DayCount struct {
	Day    string `json:"day"`
	Clicks int64  `json:"clicks"`
}

// Stats is what the stats endpoint returns.
type Stats struct {
	Code           string      `json:"code"`
	TotalClicks    int64       `json:"totalClicks"`
	UniqueVisitors uint64      `json:"uniqueVisitors"` // HyperLogLog estimate (±3%)
	Daily          []DayCount  `json:"daily"`          // last N days, oldest first, zero-filled
	TopReferrers   []topk.Item `json:"topReferrers"`
}

// Store persists aggregated statistics.
type Store interface {
	Apply(ctx context.Context, b Batch) error
	Raw(ctx context.Context, code string) (daily, referrers map[string]int64, visitors *hll.Sketch, err error)
}

// Build turns raw stored numbers into a Stats response (shared by every Store: DRY).
func Build(code string, daily, refs map[string]int64, visitors *hll.Sketch, days int, now time.Time) Stats {
	s := Stats{Code: code, TopReferrers: topk.Top(refs, 5)}
	for _, n := range daily {
		s.TotalClicks += n
	}
	if visitors != nil {
		s.UniqueVisitors = visitors.Count()
	}
	// Zero-fill: a day with no clicks must appear as 0, or a chart would
	// connect Monday straight to Thursday and hide the quiet days.
	for i := days - 1; i >= 0; i-- {
		d := now.UTC().AddDate(0, 0, -i).Format("2006-01-02")
		s.Daily = append(s.Daily, DayCount{Day: d, Clicks: daily[d]})
	}
	if s.TopReferrers == nil {
		s.TopReferrers = []topk.Item{}
	}
	return s
}

// MemoryStore keeps stats in maps.
type MemoryStore struct {
	mu        sync.Mutex
	daily     map[string]map[string]int64
	referrers map[string]map[string]int64
	visitors  map[string]*hll.Sketch
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{daily: map[string]map[string]int64{}, referrers: map[string]map[string]int64{}, visitors: map[string]*hll.Sketch{}}
}

func (m *MemoryStore) Apply(_ context.Context, b Batch) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	addAll(m.daily, b.Daily)
	addAll(m.referrers, b.Referrers)
	for code, sk := range b.Visitors {
		if m.visitors[code] == nil {
			m.visitors[code] = &hll.Sketch{}
		}
		m.visitors[code].Merge(sk) // HLL merge: register-wise max
	}
	return nil
}

func addAll(dst, src map[string]map[string]int64) {
	for outer, inner := range src {
		if dst[outer] == nil {
			dst[outer] = map[string]int64{}
		}
		for k, v := range inner {
			dst[outer][k] += v
		}
	}
}

func (m *MemoryStore) Raw(_ context.Context, code string) (map[string]int64, map[string]int64, *hll.Sketch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return copyMap(m.daily[code]), copyMap(m.referrers[code]), m.visitors[code], nil
}

func copyMap(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// SortedDays is a helper for tests and logs.
func SortedDays(m map[string]int64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
