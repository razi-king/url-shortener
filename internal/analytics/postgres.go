package analytics

import (
	"context"
	"database/sql"
	"errors"

	"github.com/razi-king/url-shortener/internal/hll"
)

// PostgresStore persists stats.
type PostgresStore struct{ DB *sql.DB }

const Schema = `
CREATE TABLE IF NOT EXISTS click_daily (
    code TEXT NOT NULL, day DATE NOT NULL, clicks BIGINT NOT NULL,
    PRIMARY KEY (code, day));
CREATE TABLE IF NOT EXISTS click_referrers (
    code TEXT NOT NULL, referrer TEXT NOT NULL, clicks BIGINT NOT NULL,
    PRIMARY KEY (code, referrer));
CREATE TABLE IF NOT EXISTS click_visitors (
    code TEXT PRIMARY KEY, sketch BYTEA NOT NULL);`

// Apply writes one batch in ONE transaction: either every counter of the
// batch is added or none (so a retry after a failure does not half-apply).
func (p PostgresStore) Apply(ctx context.Context, b Batch) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// UPSERT: insert the row, or if it exists ADD to it. One statement, atomic.
	for code, days := range b.Daily {
		for day, n := range days {
			if _, err := tx.ExecContext(ctx, `INSERT INTO click_daily (code, day, clicks) VALUES ($1,$2,$3)
				ON CONFLICT (code, day) DO UPDATE SET clicks = click_daily.clicks + EXCLUDED.clicks`, code, day, n); err != nil {
				return err
			}
		}
	}
	for code, refs := range b.Referrers {
		for ref, n := range refs {
			if _, err := tx.ExecContext(ctx, `INSERT INTO click_referrers (code, referrer, clicks) VALUES ($1,$2,$3)
				ON CONFLICT (code, referrer) DO UPDATE SET clicks = click_referrers.clicks + EXCLUDED.clicks`, code, ref, n); err != nil {
				return err
			}
		}
	}
	for code, sk := range b.Visitors {
		// Read-merge-write the sketch. FOR UPDATE locks the row so two
		// consumers could never lose each other's update (with Kafka keyed by
		// code it is one consumer per code anyway; the lock makes it safe regardless).
		var raw []byte
		err := tx.QueryRowContext(ctx, `SELECT sketch FROM click_visitors WHERE code = $1 FOR UPDATE`, code).Scan(&raw)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		merged := hll.FromBytes(raw)
		merged.Merge(sk)
		if _, err := tx.ExecContext(ctx, `INSERT INTO click_visitors (code, sketch) VALUES ($1,$2)
			ON CONFLICT (code) DO UPDATE SET sketch = EXCLUDED.sketch`, code, merged.Bytes()); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (p PostgresStore) Raw(ctx context.Context, code string) (map[string]int64, map[string]int64, *hll.Sketch, error) {
	daily, err := p.pairs(ctx, `SELECT to_char(day, 'YYYY-MM-DD'), clicks FROM click_daily WHERE code = $1`, code)
	if err != nil {
		return nil, nil, nil, err
	}
	refs, err := p.pairs(ctx, `SELECT referrer, clicks FROM click_referrers WHERE code = $1`, code)
	if err != nil {
		return nil, nil, nil, err
	}
	var raw []byte
	err = p.DB.QueryRowContext(ctx, `SELECT sketch FROM click_visitors WHERE code = $1`, code).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return daily, refs, nil, nil
	}
	return daily, refs, hll.FromBytes(raw), err
}

// pairs reads (string, int64) rows into a map (shared by both queries: DRY).
func (p PostgresStore) pairs(ctx context.Context, q, code string) (map[string]int64, error) {
	rows, err := p.DB.QueryContext(ctx, q, code)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var k string
		var v int64
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, rows.Err()
}
