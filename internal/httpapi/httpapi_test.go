package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/razi-king/url-shortener/internal/analytics"
	"github.com/razi-king/url-shortener/internal/bloom"
	"github.com/razi-king/url-shortener/internal/cache"
	"github.com/razi-king/url-shortener/internal/events"
	"github.com/razi-king/url-shortener/internal/idgen"
	"github.com/razi-king/url-shortener/internal/links"
)

// system wires everything with real Redis protocol (miniredis), memory stores and the memory bus.
func system(t *testing.T) (*httptest.Server, *links.Service, analytics.Store, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rc, _ := cache.NewRedis("redis://" + mr.Addr())
	svc := links.NewService(links.NewMemoryStore(), rc, bloom.New(10_000, 0.01), idgen.Default(), "sho.rt", nil)
	bus := events.NewMemoryBus()
	tracker := events.NewTracker(bus, 1000)
	stats := analytics.NewMemoryStore()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go tracker.Run(ctx)
	go bus.Consume(ctx, "analytics", func(ctx context.Context, b []events.Click) error { return stats.Apply(ctx, analytics.Aggregate(b)) })
	srv := &Server{Links: svc, Tracker: tracker, Stats: stats, BaseURL: "https://sho.rt", Page: http.NotFoundHandler(),
		Metrics: func() map[string]any { return nil }, Now: func() time.Time { return time.Now().UTC() }}
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	return ts, svc, stats, mr
}

var noFollow = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func shorten(t *testing.T, base, body string) (int, map[string]any) {
	resp, err := http.Post(base+"/api/v1/links", "application/json", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestShortenRedirectAndStats(t *testing.T) {
	ts, svc, _, mr := system(t)
	code, out := shorten(t, ts.URL, `{"url":"https://example.com/a/very/long/path?x=1"}`)
	if code != 201 || len(out["code"].(string)) != 7 || out["shortUrl"] != "https://sho.rt/"+out["code"].(string) {
		t.Fatalf("shorten: %d %v", code, out)
	}
	short := out["code"].(string)

	// 3 visitors, one of them twice, from two referrers.
	for i, v := range []struct{ ip, ref string }{{"1.1.1.1", "https://twitter.com/x"}, {"2.2.2.2", "https://twitter.com/y"},
		{"3.3.3.3", ""}, {"1.1.1.1", "https://twitter.com/x"}} {
		req, _ := http.NewRequest("GET", ts.URL+"/"+short, nil)
		req.Header.Set("X-Forwarded-For", v.ip)
		req.Header.Set("Referer", v.ref)
		resp, err := noFollow.Do(req)
		if err != nil || resp.StatusCode != 302 || resp.Header.Get("Location") != "https://example.com/a/very/long/path?x=1" {
			t.Fatalf("redirect %d: %v %v", i, resp.StatusCode, err)
		}
	}
	// The first redirect read the database; the rest were Redis hits.
	if svc.DBReads.Load() != 1 || svc.CacheHits.Load() != 3 || !mr.Exists("url:"+short) {
		t.Fatalf("db=%d cache=%d", svc.DBReads.Load(), svc.CacheHits.Load())
	}

	// Analytics arrive asynchronously (tracker batches every second).
	var st analytics.Stats
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		resp, _ := http.Get(ts.URL + "/api/v1/links/" + short + "/stats")
		json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if st.TotalClicks == 4 {
			break
		}
	}
	if st.TotalClicks != 4 || st.UniqueVisitors != 3 || len(st.Daily) != 14 || st.Daily[13].Clicks != 4 {
		t.Fatalf("stats: %+v", st)
	}
	if st.TopReferrers[0].Name != "twitter.com" || st.TopReferrers[0].Count != 3 {
		t.Fatalf("referrers: %+v", st.TopReferrers)
	}
}

func TestUnknownCodesNeverReachTheDatabase(t *testing.T) {
	ts, svc, _, _ := system(t)
	for _, c := range []string{"zzzzzzz", "nothere", "abc1234"} {
		resp, _ := noFollow.Get(ts.URL + "/" + c)
		if resp.StatusCode != 404 {
			t.Fatalf("%s: %d", c, resp.StatusCode)
		}
	}
	if svc.DBReads.Load() != 0 || svc.BloomRejects.Load() != 3 {
		t.Fatalf("db reads %d, bloom rejects %d: unknown codes must stop at the Bloom filter", svc.DBReads.Load(), svc.BloomRejects.Load())
	}
}

func TestValidationAliasAndExpiry(t *testing.T) {
	ts, _, _, mr := system(t)
	for _, bad := range []string{`{"url":"javascript:alert(1)"}`, `{"url":"ftp://x.com"}`, `{"url":"https://sho.rt/abc"}`,
		`{"url":"https://ok.com","alias":"a b"}`, `{"url":"https://ok.com","alias":"api"}`} {
		if code, _ := shorten(t, ts.URL, bad); code != 400 {
			t.Errorf("%s: %d, want 400", bad, code)
		}
	}
	if code, _ := shorten(t, ts.URL, `{"url":"https://razi.dev","alias":"razi-portfolio"}`); code != 201 {
		t.Fatal("custom alias")
	}
	if code, _ := shorten(t, ts.URL, `{"url":"https://other.com","alias":"razi-portfolio"}`); code != 409 {
		t.Fatal("duplicate alias must be 409")
	}
	_, out := shorten(t, ts.URL, `{"url":"https://soon.gone","ttlHours":1}`)
	short := out["code"].(string)
	if resp, _ := noFollow.Get(ts.URL + "/" + short); resp.StatusCode != 302 {
		t.Fatal("not expired yet")
	}
	if ttl := mr.TTL("url:" + short); ttl > time.Hour || ttl <= 0 {
		t.Fatalf("cache TTL %v must not outlive the link's 1 h expiry", ttl)
	}
}
