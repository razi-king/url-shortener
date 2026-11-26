// Package httpapi serves the API, the redirects and the page.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/razi-king/url-shortener/internal/analytics"
	"github.com/razi-king/url-shortener/internal/events"
	"github.com/razi-king/url-shortener/internal/links"
)

// Server bundles the handlers' dependencies.
type Server struct {
	Links   *links.Service
	Tracker *events.Tracker
	Stats   analytics.Store
	BaseURL string // e.g. "http://localhost:8080": used to build the full short URL
	Page    http.Handler
	Metrics func() map[string]any
	Now     func() time.Time
}

// Routes: API under /api, health and metrics, the page at "/", and every
// other single-segment path is a short code.
func (s *Server) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/links", s.shorten)
	mux.HandleFunc("GET /api/v1/links/{code}", s.info)
	mux.HandleFunc("GET /api/v1/links/{code}/stats", s.stats)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, s.Metrics()) })
	mux.Handle("GET /{$}", s.Page) // {$} = exactly "/" (Go 1.22 pattern)
	mux.HandleFunc("GET /{code}", s.redirect)
	return mux
}

func (s *Server) shorten(w http.ResponseWriter, r *http.Request) {
	var req links.ShortenRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 8192)).Decode(&req); err != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid JSON"})
		return
	}
	l, err := s.Links.Shorten(r.Context(), req)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"code": l.Code, "shortUrl": s.BaseURL + "/" + l.Code, "url": l.URL,
		"createdAt": l.CreatedAt, "expiresAt": l.ExpiresAt})
}

// redirect is THE hot path.
//
// 302 FOUND, NOT 301 MOVED PERMANENTLY. Browsers cache a 301 forever and go
// straight to the destination next time, without asking us: fewer requests,
// but no click is ever counted again and the link can never be changed. A 302
// (with Cache-Control: no-store) means every click comes through us.
func (s *Server) redirect(w http.ResponseWriter, r *http.Request) {
	code := r.PathValue("code")
	url, err := s.Links.Resolve(r.Context(), code)
	if err != nil {
		writeErr(w, err)
		return
	}
	s.Tracker.Track(events.Click{Code: code, At: s.Now(), Referrer: events.RefererHost(r.Referer()),
		VisitorID: events.VisitorID(clientIP(r), r.UserAgent(), s.Now())}) // non-blocking
	w.Header().Set("Cache-Control", "private, no-store")
	http.Redirect(w, r, url, http.StatusFound)
}

func (s *Server) info(w http.ResponseWriter, r *http.Request) {
	l, err := s.Links.Get(r.Context(), r.PathValue("code"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, l)
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	code := r.PathValue("code")
	if _, err := s.Links.Get(r.Context(), code); err != nil {
		writeErr(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	daily, refs, vis, err := s.Stats.Raw(ctx, code)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, analytics.Build(code, daily, refs, vis, 14, s.Now()))
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		ip, _, _ := strings.Cut(xff, ",")
		return strings.TrimSpace(ip)
	}
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	return host
}

func writeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, links.ErrNotFound):
		writeJSON(w, 404, map[string]string{"error": "short link not found"})
	case errors.Is(err, links.ErrInvalid):
		writeJSON(w, 400, map[string]string{"error": err.Error()})
	case errors.Is(err, links.ErrCodeTaken):
		writeJSON(w, 409, map[string]string{"error": err.Error()})
	default:
		writeJSON(w, 500, map[string]string{"error": "internal error"})
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
