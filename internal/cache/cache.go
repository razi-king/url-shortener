// Package cache keeps code → URL mappings in Redis so most redirects never
// touch the database.
//
// CACHE-ASIDE PATTERN: the application asks the cache first; on a miss it
// reads the database and then fills the cache. The cache is never the
// source of truth, so losing it only costs speed.
package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// Result of a lookup.
type Result int

const (
	Miss     Result = iota // not cached: ask the database
	Hit                    // cached URL
	Negative               // cached "this code does not exist"
)

// Cache is implemented by Redis and Noop.
type Cache interface {
	Get(ctx context.Context, code string) (string, Result)
	Set(ctx context.Context, code, url string, ttl time.Duration)
	// SetMissing remembers that a code does NOT exist (NEGATIVE CACHING), so
	// repeated requests for a deleted or mistyped code stop hitting the database.
	SetMissing(ctx context.Context, code string, ttl time.Duration)
}

const missingMarker = "\x00" // a value no real URL can be

// Redis is a Cache on Redis.
type Redis struct{ rdb *redis.Client }

func NewRedis(url string) (*Redis, error) {
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	opt.ReadTimeout, opt.WriteTimeout = 100*time.Millisecond, 100*time.Millisecond // a slow cache is worse than none
	return &Redis{rdb: redis.NewClient(opt)}, nil
}

func (r *Redis) Get(ctx context.Context, code string) (string, Result) {
	v, err := r.rdb.Get(ctx, "url:"+code).Result()
	switch {
	case errors.Is(err, redis.Nil), err != nil: // not there, or Redis trouble: FAIL OPEN to the database
		return "", Miss
	case v == missingMarker:
		return "", Negative
	default:
		return v, Hit
	}
}

func (r *Redis) Set(ctx context.Context, code, url string, ttl time.Duration) {
	r.rdb.Set(ctx, "url:"+code, url, ttl)
}

func (r *Redis) SetMissing(ctx context.Context, code string, ttl time.Duration) {
	r.rdb.Set(ctx, "url:"+code, missingMarker, ttl)
}

func (r *Redis) Close() error { return r.rdb.Close() }

// Noop caches nothing (no Redis configured).
type Noop struct{}

func (Noop) Get(context.Context, string) (string, Result)       { return "", Miss }
func (Noop) Set(context.Context, string, string, time.Duration) {}
func (Noop) SetMissing(context.Context, string, time.Duration)  {}
