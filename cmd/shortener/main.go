// Command shortener runs the URL shortener.
//
//	ROLE=all        API + redirects + analytics consumer (default)
//	ROLE=api        API + redirects only (scale out for traffic)
//	ROLE=analytics  Kafka consumer only (scale up to the number of partitions)
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "github.com/lib/pq"

	"github.com/razi-king/url-shortener/internal/analytics"
	"github.com/razi-king/url-shortener/internal/bloom"
	"github.com/razi-king/url-shortener/internal/cache"
	"github.com/razi-king/url-shortener/internal/events"
	"github.com/razi-king/url-shortener/internal/httpapi"
	"github.com/razi-king/url-shortener/internal/idgen"
	"github.com/razi-king/url-shortener/internal/links"
	"github.com/razi-king/url-shortener/web"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "shortener"))
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	role := env("ROLE", "all")
	now := func() time.Time { return time.Now().UTC() }
	// Short links are built from BASE_URL. On Render, RENDER_EXTERNAL_URL is the
	// service's public https address, so links work there with no setup.
	// Set BASE_URL yourself when you add a custom (shorter) domain.
	baseURL := strings.TrimRight(env("BASE_URL", env("RENDER_EXTERNAL_URL", "http://localhost:"+env("PORT", "8080"))), "/")
	ownHost := ""
	if u, err := url.Parse(baseURL); err == nil {
		ownHost = u.Hostname()
	}

	// Storage: Postgres or memory.
	var linkStore links.Store = links.NewMemoryStore()
	var statStore analytics.Store = analytics.NewMemoryStore()
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := migrate(ctx, db, links.Schema+analytics.Schema); err != nil {
			return err
		}
		linkStore, statStore = links.PostgresStore{DB: db}, analytics.PostgresStore{DB: db}
	}

	// Cache: Redis or nothing.
	var c cache.Cache = cache.Noop{}
	if u := os.Getenv("REDIS_URL"); u != "" {
		r, err := cache.NewRedis(u)
		if err != nil {
			return err
		}
		defer r.Close()
		c = r
	}

	// Click bus: Kafka or in-memory.
	var bus events.Bus = events.NewMemoryBus()
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		k := events.NewKafka(strings.Split(b, ","))
		defer k.Close()
		// create the topic before the first click, so no batch is lost to auto-creation
		if err := k.EnsureTopic(ctx, 3); err != nil {
			return fmt.Errorf("create kafka topic: %w", err)
		}
		bus = k
	}

	svc := links.NewService(linkStore, c, bloom.New(1_000_000, 0.01), idgen.Default(), ownHost, now)
	if err := svc.WarmFilter(ctx); err != nil {
		return err
	}
	tracker := events.NewTracker(bus, 10_000)

	var wg sync.WaitGroup
	start := func(name string, fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(); err != nil {
				slog.Error(name, "err", err)
				stop()
			}
		}()
	}
	if role == "all" || role == "analytics" {
		start("analytics", func() error {
			return bus.Consume(ctx, "analytics", func(ctx context.Context, batch []events.Click) error {
				return statStore.Apply(ctx, analytics.Aggregate(batch))
			})
		})
	}
	if role == "all" || role == "api" {
		start("tracker", func() error { return tracker.Run(ctx) })
		srv := &httpapi.Server{Links: svc, Tracker: tracker, Stats: statStore, BaseURL: baseURL, Now: now,
			Page: http.FileServerFS(web.Files),
			Metrics: func() map[string]any {
				return map[string]any{"bloomRejects": svc.BloomRejects.Load(), "cacheHits": svc.CacheHits.Load(),
					"cacheNegativeHits": svc.CacheNegative.Load(), "dbReads": svc.DBReads.Load(),
					"clicksPublished": tracker.Published.Load(), "clicksDropped": tracker.Dropped.Load()}
			}}
		hs := &http.Server{Addr: ":" + env("PORT", "8080"), Handler: srv.Routes(), ReadHeaderTimeout: 5 * time.Second}
		start("http", func() error {
			go func() { <-ctx.Done(); hs.Shutdown(context.Background()) }()
			if err := hs.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		})
	}
	slog.Info("started", "role", role, "base", baseURL)
	<-ctx.Done()
	wg.Wait()
	return nil
}

// migrate creates the tables, holding a Postgres advisory lock while it does.
//
// Why: the api and analytics containers start at the same moment and both run
// CREATE TABLE IF NOT EXISTS. "IF NOT EXISTS" is not race-safe in Postgres:
// two sessions can both see "missing" and the second fails with a duplicate
// key on pg_class. The transaction-scoped lock makes them take turns; the
// second one then finds the tables and does nothing. The lock is released
// automatically when the transaction ends.
func migrate(ctx context.Context, db *sql.DB, schema string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback() // no-op after Commit
	// 7477 is an arbitrary app-wide lock id ("SHRT" would not fit in a bigint nicely)
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(7477)`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	return tx.Commit()
}
