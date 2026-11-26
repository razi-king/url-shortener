package links

import (
	"context"
	"testing"
	"time"

	"github.com/razi-king/url-shortener/internal/bloom"
	"github.com/razi-king/url-shortener/internal/cache"
	"github.com/razi-king/url-shortener/internal/idgen"
)

func TestExpiredLinkIsNotFound(t *testing.T) {
	now := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	svc := NewService(NewMemoryStore(), cache.Noop{}, bloom.New(100, 0.01), idgen.Default(), "", func() time.Time { return now })
	l, _ := svc.Shorten(context.Background(), ShortenRequest{URL: "https://x.com", TTLHours: 2})
	if _, err := svc.Resolve(context.Background(), l.Code); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)
	if _, err := svc.Resolve(context.Background(), l.Code); err != ErrNotFound {
		t.Fatalf("expired: %v", err)
	}
}
