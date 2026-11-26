// Package events carries click events from the redirect path to analytics.
package events

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/url"
	"sync/atomic"
	"time"
)

// Topic is the Kafka topic for clicks.
const Topic = "clicks"

// Click is one redirect.
type Click struct {
	Code      string    `json:"code"`
	At        time.Time `json:"at"`
	Referrer  string    `json:"referrer"`  // host only ("twitter.com"), or "direct"
	VisitorID string    `json:"visitorId"` // a hash, never the raw IP (privacy)
}

// VisitorID derives a pseudonymous visitor id from IP + User-Agent + a daily
// salt. PRIVACY: raw IP addresses are personal data (GDPR, India's DPDP Act);
// a salted hash still lets us count unique visitors without storing who they are.
func VisitorID(ip, userAgent string, day time.Time) string {
	sum := sha256.Sum256([]byte(ip + "|" + userAgent + "|" + day.Format("2006-01-02")))
	return hex.EncodeToString(sum[:8]) // 64 bits is plenty for counting
}

// RefererHost reduces a Referer header to its host, or "direct".
func RefererHost(ref string) string {
	if u, err := url.Parse(ref); err == nil && u.Host != "" {
		return u.Hostname()
	}
	return "direct"
}

// Bus moves batches of clicks. Kafka in production, memory for tests/demos.
type Bus interface {
	Publish(ctx context.Context, clicks []Click) error
	// Consume delivers BATCHES; returning nil acknowledges (commits) the batch.
	Consume(ctx context.Context, group string, handle func(ctx context.Context, batch []Click) error) error
}

// Tracker sits between the redirect handler and the Bus.
//
// The redirect must stay FAST: the user is waiting to reach the real page.
// So Track only drops the click into a buffered channel (nanoseconds) and
// returns. A background loop collects clicks into BATCHES (up to 500, or
// whatever arrived within 1 s) and publishes them in one call. If the buffer
// is full (Kafka down for a while), clicks are DROPPED and counted: losing a
// few analytics events is better than slowing every redirect.
type Tracker struct {
	ch        chan Click
	bus       Bus
	maxBatch  int
	maxWait   time.Duration
	Published atomic.Int64
	Dropped   atomic.Int64
}

func NewTracker(bus Bus, buffer int) *Tracker {
	return &Tracker{ch: make(chan Click, buffer), bus: bus, maxBatch: 500, maxWait: time.Second}
}

// Track never blocks.
func (t *Tracker) Track(c Click) {
	select {
	case t.ch <- c:
	default:
		t.Dropped.Add(1)
	}
}

// Run batches and publishes until ctx ends, then flushes what is left.
func (t *Tracker) Run(ctx context.Context) error {
	batch := make([]Click, 0, t.maxBatch)
	timer := time.NewTimer(t.maxWait)
	defer timer.Stop()
	flush := func() {
		if len(batch) == 0 {
			return
		}
		pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := t.bus.Publish(pctx, batch); err != nil {
			slog.Warn("click batch lost", "clicks", len(batch), "err", err)
			t.Dropped.Add(int64(len(batch)))
		} else {
			t.Published.Add(int64(len(batch)))
		}
		batch = batch[:0] // reuse the array
	}
	for {
		select {
		case c := <-t.ch:
			if batch = append(batch, c); len(batch) >= t.maxBatch {
				flush() // size trigger
			}
		case <-timer.C:
			flush() // time trigger: a quiet period still gets published within 1 s
			timer.Reset(t.maxWait)
		case <-ctx.Done():
			for len(t.ch) > 0 { // drain what is buffered before exiting
				batch = append(batch, <-t.ch)
			}
			flush()
			return nil
		}
	}
}
