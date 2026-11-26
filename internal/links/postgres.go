package links

import (
	"context"
	"database/sql"
	"errors"

	"github.com/lib/pq"
)

// PostgresStore persists links.
type PostgresStore struct{ DB *sql.DB }

// Schema creates the table and the counter. A SEQUENCE is Postgres's
// built-in atomic counter: nextval() never returns the same number twice,
// even with many servers calling it at once, which is exactly what the code
// generator needs.
const Schema = `
CREATE SEQUENCE IF NOT EXISTS link_ids START 0 MINVALUE 0;
CREATE TABLE IF NOT EXISTS links (
    code       TEXT PRIMARY KEY,      -- the short code IS the key: redirects are one index lookup
    url        TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ
);`

func (p PostgresStore) NextID(ctx context.Context) (uint64, error) {
	var n int64
	err := p.DB.QueryRowContext(ctx, `SELECT nextval('link_ids')`).Scan(&n)
	return uint64(n), err
}

func (p PostgresStore) Create(ctx context.Context, l Link) error {
	_, err := p.DB.ExecContext(ctx, `INSERT INTO links (code, url, created_at, expires_at) VALUES ($1,$2,$3,$4)`,
		l.Code, l.URL, l.CreatedAt, l.ExpiresAt)
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == "23505" { // unique_violation
		return ErrCodeTaken
	}
	return err
}

func (p PostgresStore) Get(ctx context.Context, code string) (Link, error) {
	var l Link
	var exp sql.NullTime
	err := p.DB.QueryRowContext(ctx, `SELECT code, url, created_at, expires_at FROM links WHERE code = $1`, code).
		Scan(&l.Code, &l.URL, &l.CreatedAt, &exp)
	if errors.Is(err, sql.ErrNoRows) {
		return Link{}, ErrNotFound
	}
	if exp.Valid {
		t := exp.Time.UTC()
		l.ExpiresAt = &t
	}
	l.CreatedAt = l.CreatedAt.UTC()
	return l, err
}

func (p PostgresStore) AllCodes(ctx context.Context, fn func(string)) error {
	rows, err := p.DB.QueryContext(ctx, `SELECT code FROM links`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return err
		}
		fn(c)
	}
	return rows.Err()
}
