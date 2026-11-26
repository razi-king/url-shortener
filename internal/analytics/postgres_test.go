package analytics

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"

	"github.com/razi-king/url-shortener/internal/events"
	"github.com/razi-king/url-shortener/internal/links"
)

// Both stores must produce the same statistics from the same clicks (Liskov).
func TestStoresAgree(t *testing.T) {
	stores := map[string]Store{"memory": NewMemoryStore()}
	if dsn := os.Getenv("TEST_DATABASE_URL"); dsn != "" {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		db.Exec(`DROP TABLE IF EXISTS click_daily, click_referrers, click_visitors, links; DROP SEQUENCE IF EXISTS link_ids`)
		if _, err := db.Exec(links.Schema + Schema); err != nil {
			t.Fatal(err)
		}
		stores["postgres"] = PostgresStore{DB: db}
		// The links store too: sequence numbers and duplicate aliases.
		ls := links.PostgresStore{DB: db}
		a, _ := ls.NextID(context.Background())
		b, _ := ls.NextID(context.Background())
		if b != a+1 {
			t.Fatalf("sequence: %d then %d", a, b)
		}
		ls.Create(context.Background(), links.Link{Code: "abcd", URL: "https://x", CreatedAt: time.Now()})
		if err := ls.Create(context.Background(), links.Link{Code: "abcd", URL: "https://y", CreatedAt: time.Now()}); err != links.ErrCodeTaken {
			t.Fatalf("duplicate: %v", err)
		}
	} else {
		t.Log("TEST_DATABASE_URL not set: testing the memory store only")
	}
	now := time.Now().UTC()
	clicks := []events.Click{
		{Code: "c1", At: now, Referrer: "twitter.com", VisitorID: "v1"},
		{Code: "c1", At: now, Referrer: "twitter.com", VisitorID: "v1"},
		{Code: "c1", At: now.AddDate(0, 0, -1), Referrer: "direct", VisitorID: "v2"},
	}
	for name, s := range stores {
		ctx := context.Background()
		// Two batches, as two consumer rounds would deliver them.
		if err := s.Apply(ctx, Aggregate(clicks[:2])); err != nil {
			t.Fatal(name, err)
		}
		if err := s.Apply(ctx, Aggregate(clicks[2:])); err != nil {
			t.Fatal(name, err)
		}
		d, r, v, err := s.Raw(ctx, "c1")
		if err != nil {
			t.Fatal(name, err)
		}
		st := Build("c1", d, r, v, 7, now)
		if st.TotalClicks != 3 || st.UniqueVisitors != 2 || st.Daily[6].Clicks != 2 || st.Daily[5].Clicks != 1 || st.TopReferrers[0].Name != "twitter.com" {
			t.Fatalf("%s: %+v", name, st)
		}
	}
}
