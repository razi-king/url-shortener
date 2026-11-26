// Package links creates short links and resolves them back to URLs.
package links

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// Link is one short link.
type Link struct {
	Code      string     `json:"code"`
	URL       string     `json:"url"`
	CreatedAt time.Time  `json:"createdAt"`
	ExpiresAt *time.Time `json:"expiresAt,omitempty"` // nil = never
}

// Expired reports whether the link has passed its expiry.
func (l Link) Expired(now time.Time) bool { return l.ExpiresAt != nil && !now.Before(*l.ExpiresAt) }

var (
	ErrNotFound  = errors.New("link not found")
	ErrCodeTaken = errors.New("that alias is already taken")
	ErrInvalid   = errors.New("invalid link")
)

// Store persists links and hands out sequence numbers.
type Store interface {
	NextID(ctx context.Context) (uint64, error) // a counter: 0, 1, 2, ... (Postgres SEQUENCE)
	Create(ctx context.Context, l Link) error   // ErrCodeTaken if the code exists
	Get(ctx context.Context, code string) (Link, error)
	AllCodes(ctx context.Context, fn func(code string)) error // to warm the Bloom filter at start-up
}

// aliasRE: custom aliases are 4–32 letters, digits, '-' or '_'.
var aliasRE = regexp.MustCompile(`^[A-Za-z0-9_-]{4,32}$`)

// reserved paths would clash with our own routes.
var reserved = map[string]bool{"api": true, "healthz": true, "metrics": true, "static": true}

// ValidateURL checks a destination URL.
//
// SECURITY: only http and https. A "javascript:" or "data:" URL behind a
// trusted-looking short link is a classic phishing / XSS trick. Links to the
// shortener itself are refused too, so nobody can build redirect loops.
func ValidateURL(raw, ownHost string) (string, error) {
	raw = strings.TrimSpace(raw)
	if len(raw) > 2048 {
		return "", fmt.Errorf("%w: URL longer than 2048 characters", ErrInvalid)
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("%w: only absolute http(s) URLs are allowed", ErrInvalid)
	}
	if ownHost != "" && strings.EqualFold(u.Hostname(), ownHost) {
		return "", fmt.Errorf("%w: cannot shorten a link to this shortener", ErrInvalid)
	}
	return u.String(), nil
}

// ValidateAlias checks a custom alias.
func ValidateAlias(a string) error {
	if !aliasRE.MatchString(a) || reserved[strings.ToLower(a)] {
		return fmt.Errorf("%w: alias must be 4-32 of A-Z a-z 0-9 - _ and not a reserved word", ErrInvalid)
	}
	return nil
}
