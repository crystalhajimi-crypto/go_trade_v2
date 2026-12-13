package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const applicationID = 0x47545632
const SchemaVersion = 1

// DB owns a single SQLite connection pool. Do not use its SQL callbacks for
// network I/O, nested DB operations, or transaction control.
type DB struct {
	db   *sql.DB
	path string
}

var ErrNotGoTrade = errors.New("not a GoTrade V2 database")

func dsn(path, mode string) string {
	p := filepath.ToSlash(path)
	if runtime.GOOS == "windows" && !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	u := url.URL{Scheme: "file", Path: p}
	q := u.Query()
	q.Set("mode", mode)
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "foreign_keys(1)")
	q.Add("_pragma", "synchronous(FULL)")
	q.Set("_txlock", "immediate")
	u.RawQuery = q.Encode()
	return u.String()
}

func connect(ctx context.Context, path, mode string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dsn(path, mode))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// Create exclusively reserves a NEW path; existing files, including old databases,
// are never opened for initialization. Failed initialization is left for inspection.
func Create(ctx context.Context, path string) (*DB, error) {
	p, err := filepath.Abs(path)
	if err != nil || path == "" {
		return nil, fmt.Errorf("invalid database path")
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	return open(ctx, p, true)
}

// Open only opens an already marked V2 database; no automatic file creation.
func Open(ctx context.Context, path string) (*DB, error) {
	p, err := filepath.Abs(path)
	if err != nil || path == "" {
		return nil, fmt.Errorf("invalid database path")
	}
	probe, err := connect(ctx, p, "ro")
	if err != nil {
		return nil, err
	}
	var id int
	err = probe.QueryRowContext(ctx, "PRAGMA application_id").Scan(&id)
	closeErr := probe.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if id != applicationID {
		return nil, ErrNotGoTrade
	}
	return open(ctx, p, false)
}

func open(ctx context.Context, path string, fresh bool) (*DB, error) {
	db, err := connect(ctx, path, "rw")
	if err != nil {
		return nil, err
	}
	d := &DB{db: db, path: path}
	if err := d.migrate(ctx, fresh, migrations); err != nil {
		db.Close()
		return nil, err
	}
	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
		db.Close()
		return nil, err
	}
	if !strings.EqualFold(mode, "wal") {
		db.Close()
		return nil, fmt.Errorf("WAL unavailable")
	}
	return d, nil
}

func (d *DB) Close() error { return d.db.Close() }

// Write uses an IMMEDIATE transaction and rolls back on error, cancellation or panic.
// Keep callbacks short. Commit failure must be reconciled before retrying external work.
func (d *DB) Write(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Query provides read access for short callbacks; the callback must not mutate
// state or retain rows/connections. Close rows before returning.
func (d *DB) Query(ctx context.Context, fn func(*sql.Conn) error) error {
	c, err := d.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	return fn(c)
}

type migration struct {
	version int
	sql     string
}

var migrations = []migration{{1, `
CREATE TABLE task_state (
 job_id TEXT PRIMARY KEY NOT NULL,
 scope TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('pending','running','paused','succeeded','failed','canceled')),
 cursor TEXT,
 watermark INTEGER,
 budget_limit INTEGER NOT NULL CHECK(budget_limit >= 0),
 budget_used INTEGER NOT NULL DEFAULT 0 CHECK(budget_used >= 0 AND budget_used <= budget_limit),
 generation INTEGER NOT NULL DEFAULT 0 CHECK(generation >= 0),
 owner TEXT,
 lease_until_ms INTEGER,
 retry_at_ms INTEGER,
 updated_at_ms INTEGER NOT NULL,
 CHECK((status='running' AND owner IS NOT NULL AND lease_until_ms IS NOT NULL)
    OR (status<>'running' AND owner IS NULL AND lease_until_ms IS NULL))
);
CREATE INDEX task_ready ON task_state(status,retry_at_ms);
CREATE INDEX task_lease ON task_state(status,lease_until_ms);
CREATE TABLE task_receipt (
 job_id TEXT NOT NULL REFERENCES task_state(job_id),
 operation_id TEXT NOT NULL,
 digest TEXT NOT NULL,
 PRIMARY KEY(job_id,operation_id)
);
CREATE TABLE audit_event (
 id INTEGER PRIMARY KEY,
 occurred_at_ms INTEGER NOT NULL,
 actor TEXT NOT NULL,
 action TEXT NOT NULL,
 subject TEXT NOT NULL
);
CREATE INDEX audit_time ON audit_event(occurred_at_ms,id);
`}}

func checksum(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func (d *DB) migrate(ctx context.Context, fresh bool, steps []migration) error {
	return d.Write(ctx, func(tx *sql.Tx) error {
		var id, version int
		if err := tx.QueryRowContext(ctx, "PRAGMA application_id").Scan(&id); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return err
		}
		if fresh {
			var count int
			if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").Scan(&count); err != nil {
				return err
			}
			if id != 0 || version != 0 || count != 0 {
				return ErrNotGoTrade
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA application_id=%d", applicationID)); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, "CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, checksum TEXT NOT NULL, applied_at_ms INTEGER NOT NULL)"); err != nil {
				return err
			}
		} else if id != applicationID || version < 1 {
			return ErrNotGoTrade
		}
		if version > len(steps) {
			return fmt.Errorf("database schema %d newer than supported %d", version, len(steps))
		}
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM schema_migrations").Scan(&count); err != nil {
			return err
		}
		if count != version {
			return fmt.Errorf("migration history mismatch")
		}
		for i, step := range steps {
			if step.version != i+1 {
				return fmt.Errorf("noncontiguous migration")
			}
			digest := checksum(step.sql)
			if step.version <= version {
				var stored string
				if err := tx.QueryRowContext(ctx, "SELECT checksum FROM schema_migrations WHERE version=?", step.version).Scan(&stored); err != nil {
					return err
				}
				if stored != digest {
					return fmt.Errorf("migration %d checksum mismatch", step.version)
				}
				continue
			}
			if _, err := tx.ExecContext(ctx, step.sql); err != nil {
				return fmt.Errorf("migration %d: %w", step.version, err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO schema_migrations VALUES(?,?,?)", step.version, digest, time.Now().UTC().UnixMilli()); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", step.version)); err != nil {
				return err
			}
		}
		return nil
	})
}

// Check verifies the SQLite database and foreign keys without changing data.
func (d *DB) Check(ctx context.Context) error {
	return d.Query(ctx, func(c *sql.Conn) error {
		return integrity(ctx, c)
	})
}

type querier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func integrity(ctx context.Context, q querier) error {
	rows, err := q.QueryContext(ctx, "PRAGMA integrity_check")
	if err != nil {
		return err
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return err
		}
		if s != "ok" {
			rows.Close()
			return fmt.Errorf("integrity check: %s", s)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	rows, err = q.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		return fmt.Errorf("foreign key check failed")
	}
	return rows.Err()
}
