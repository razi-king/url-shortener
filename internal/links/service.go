package links

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/razi-king/url-shortener/internal/bloom"
	"github.com/razi-king/url-shortener/internal/cache"
	"github.com/razi-king/url-shortener/internal/idgen"
)

// Service implements shorten and resolve.
type Service struct {
	store    Store
	cache    cache.Cache
	filter   *bloom.Filter
	ids      *idgen.Scrambler
	now      func() time.Time
	ownHost  string
	cacheTTL time.Duration

	// Counters for /metrics: where did each redirect get its answer?
	BloomRejects, CacheHits, CacheNegative, DBReads atomic.Int64
}

func NewService(s Store, c cache.Cache, f *bloom.Filter, ids *idgen.Scrambler, ownHost string, now func() time.Time) *Service {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &Service{store: s, cache: c, filter: f, ids: ids, now: now, ownHost: ownHost, cacheTTL: 24 * time.Hour}
}

// WarmFilter loads every existing code into the Bloom filter at start-up.
// Until this runs the filter would reject real codes, so main calls it first.
func (s *Service) WarmFilter(ctx context.Context) error {
	return s.store.AllCodes(ctx, s.filter.Add)
}

// ShortenRequest is the API input.
type ShortenRequest struct {
	URL      string `json:"url"`
	Alias    string `json:"alias,omitempty"`
	TTLHours int    `json:"ttlHours,omitempty"` // 0 = never expires
}

// Shorten creates a link with a generated code or a custom alias.
func (s *Service) Shorten(ctx context.Context, req ShortenRequest) (Link, error) {
	u, err := ValidateURL(req.URL, s.ownHost)
	if err != nil {
		return Link{}, err
	}
	l := Link{URL: u, CreatedAt: s.now()}
	if req.TTLHours > 0 {
		exp := l.CreatedAt.Add(time.Duration(req.TTLHours) * time.Hour)
		l.ExpiresAt = &exp
	}
	if req.Alias != "" {
		if err := ValidateAlias(req.Alias); err != nil {
			return Link{}, err
		}
		l.Code = req.Alias
	} else {
		n, err := s.store.NextID(ctx) // unique counter...
		if err != nil {
			return Link{}, err
		}
		if l.Code, err = s.ids.Code(n); err != nil { // ...scrambled into a 7-char code: no collisions possible
			return Link{}, err
		}
	}
	if err := s.store.Create(ctx, l); err != nil {
		return Link{}, err // ErrCodeTaken only for custom aliases
	}
	s.filter.Add(l.Code)
	return l, nil
}

// Resolve finds the URL for a code: the hot path, run on every click.
//
// LAYERS, cheapest first:
//  1. Bloom filter (in memory, ~100 ns): "definitely not a code" → 404
//  2. Redis cache (~0.3 ms): hit → done; negative hit → 404
//  3. Postgres (~1–5 ms): the truth; then fill the cache for next time
func (s *Service) Resolve(ctx context.Context, code string) (string, error) {
	if !s.filter.MayContain(code) {
		s.BloomRejects.Add(1)
		return "", ErrNotFound
	}
	switch url, res := s.cache.Get(ctx, code); res {
	case cache.Hit:
		s.CacheHits.Add(1)
		return url, nil
	case cache.Negative:
		s.CacheNegative.Add(1)
		return "", ErrNotFound
	}
	s.DBReads.Add(1)
	l, err := s.store.Get(ctx, code)
	if errors.Is(err, ErrNotFound) || (err == nil && l.Expired(s.now())) {
		s.cache.SetMissing(ctx, code, 5*time.Minute) // a Bloom false positive or an expired link
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	ttl := s.jitter(s.cacheTTL)
	if l.ExpiresAt != nil {
		ttl = min(ttl, l.ExpiresAt.Sub(s.now())) // never cache past the link's own expiry
	}
	s.cache.Set(ctx, code, l.URL, ttl)
	return l.URL, nil
}

// Get returns link details (for the stats page).
func (s *Service) Get(ctx context.Context, code string) (Link, error) { return s.store.Get(ctx, code) }

// jitter adds ±10% randomness to a TTL so keys cached at the same moment
// (e.g. after a viral post) do not all expire at the same moment and send a
// wave of database reads: avoiding a CACHE STAMPEDE.
func (s *Service) jitter(d time.Duration) time.Duration {
	return d + time.Duration((rand.Float64()*0.2-0.1)*float64(d))
}
