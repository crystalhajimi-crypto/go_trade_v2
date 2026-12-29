package signal

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

const MaxPage = 100

// Journal owns a dedicated M06 V2 state database. One namespace per
// experiment/live stream; its configuration is checked on every open.
// SQLite IMMEDIATE transactions serialize writers and commit decisions,
// identity receipts and cursor together. No upstream database is written.
type Journal struct {
	db     *storage.DB
	config Config
}

func Create(ctx context.Context, path string, c Config) (*Journal, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	cfg, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	db, err := storage.Create(ctx, path)
	if err != nil {
		return nil, err
	}
	err = db.Write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `CREATE TABLE m06_meta(id INTEGER PRIMARY KEY CHECK(id=1),version TEXT NOT NULL,config TEXT NOT NULL,cursor INTEGER NOT NULL,last_at TEXT);
CREATE TABLE m06_decision(seq INTEGER PRIMARY KEY,input_digest TEXT NOT NULL,payload TEXT NOT NULL);
CREATE TABLE m06_identity(event_key TEXT PRIMARY KEY,event_digest TEXT NOT NULL,signal_id TEXT NOT NULL,first_seq INTEGER NOT NULL REFERENCES m06_decision(seq), invalidated INTEGER NOT NULL DEFAULT 0 CHECK(invalidated IN (0,1)));
CREATE TABLE m06_record(record_key TEXT PRIMARY KEY,event_key TEXT NOT NULL REFERENCES m06_identity(event_key));`); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO m06_meta VALUES(1,?,?,0,NULL)", Version, string(cfg))
		return err
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Journal{db: db, config: c}, nil
}

func Open(ctx context.Context, path string, c Config) (*Journal, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	db, err := storage.Open(ctx, path)
	if err != nil {
		return nil, err
	}
	var version, config string
	err = db.Query(ctx, func(conn *sql.Conn) error {
		return conn.QueryRowContext(ctx, "SELECT version,config FROM m06_meta WHERE id=1").Scan(&version, &config)
	})
	b, marshalErr := json.Marshal(c)
	if err != nil || marshalErr != nil || version != Version || config != string(b) {
		db.Close()
		return nil, fmt.Errorf("not matching M06 journal")
	}
	return &Journal{db: db, config: c}, nil
}

func (j *Journal) Close() error { return j.db.Close() }

func (j *Journal) Cursor(ctx context.Context) (int64, error) {
	var cur int64
	err := j.db.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT cursor FROM m06_meta WHERE id=1").Scan(&cur)
	})
	return cur, err
}

// Apply consumes a contiguous page from the trusted, accepted publication
// stream. Seq is assigned by that stream, not an exchange timestamp. A retry of
// the same page checks immutable input receipts, never emits a second intent.
// Commit failure is reconciled by rereading Cursor (safe to retry same page).
// In replay, pass the point-in-time clock for each availability group.
func (j *Journal) Apply(ctx context.Context, after int64, page []Item, clock domain.Clock) (int64, error) {
	if after < 0 || len(page) == 0 || len(page) > MaxPage || after > math.MaxInt64-int64(len(page)) || clock == nil {
		return 0, fmt.Errorf("invalid page")
	}
	now := clock.Now().UTC()
	if now.IsZero() {
		return 0, fmt.Errorf("missing clock")
	}
	for i, item := range page {
		if item.Seq != after+int64(i)+1 {
			return 0, fmt.Errorf("noncontiguous input: %w", domain.ErrGap)
		}
	}
	var committed int64
	err := j.db.Write(ctx, func(tx *sql.Tx) error {
		var cursor int64
		var last sql.NullString
		if err := tx.QueryRowContext(ctx, "SELECT cursor,last_at FROM m06_meta WHERE id=1").Scan(&cursor, &last); err != nil {
			return err
		}
		if after > cursor {
			return fmt.Errorf("cursor ahead: %w", domain.ErrGap)
		}
		var lastTime time.Time
		if last.Valid {
			var err error
			lastTime, err = time.Parse(time.RFC3339Nano, last.String)
			if err != nil {
				return err
			}
		}
		for _, item := range page {
			item.Event, item.Watch = canonical(item.Event, item.Watch)
			encoded, err := json.Marshal(item)
			if err != nil || len(encoded) > 64<<10 {
				return fmt.Errorf("invalid or oversized input")
			}
			inputDigest, err := hash(item)
			if err != nil {
				return err
			}
			if item.Seq <= cursor {
				var saved string
				if err = tx.QueryRowContext(ctx, "SELECT input_digest FROM m06_decision WHERE seq=?", item.Seq).Scan(&saved); err != nil {
					return err
				}
				if saved != inputDigest {
					return fmt.Errorf("sequence reuse: %w", domain.ErrConflict)
				}
				continue
			}
			if now.Before(lastTime) {
				return fmt.Errorf("clock regressed: %w", domain.ErrConflict)
			}
			if j.config.Mode == Replay && !item.Event.AvailableAt.IsZero() && !item.Event.AvailableAt.Equal(now) {
				return fmt.Errorf("replay clock must equal event availability")
			}
			d, err := Decide(j.config, item, now)
			if err != nil {
				return err
			}
			e := item.Event
			digest, err := hash(e)
			if err != nil {
				return err
			}
			rec, err := recordKey(e)
			if err != nil {
				return err
			}
			// A malformed identity or untrusted receipt must not reserve a valid
			// logical key or invalidate an accepted event. Persist its rejection.
			trusted := e.Trader.Validate() == nil && valid(e.EventID) && valid(e.RecordID) &&
				e.DecisionEligible && e.Quality == domain.QualityKnown && e.ResearchQualified && evidenceOK(e) &&
				!e.EventAt.IsZero() && !e.ObservedAt.IsZero() && !e.AvailableAt.IsZero() &&
				!e.EventAt.After(e.ObservedAt) && !e.ObservedAt.After(e.AvailableAt) &&
				(j.config.Mode != Live || e.Live)
			create := false
			var mapped string
			if trusted {
				var oldDigest, oldSignal string
				var invalid int
				err = tx.QueryRowContext(ctx, "SELECT event_key FROM m06_record WHERE record_key=?", rec).Scan(&mapped)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				err = tx.QueryRowContext(ctx, "SELECT event_digest,signal_id,invalidated FROM m06_identity WHERE event_key=?", d.EventKey).Scan(&oldDigest, &oldSignal, &invalid)
				switch {
				case errors.Is(err, sql.ErrNoRows):
					create = true
				case err != nil:
					return err
				}
				switch {
				case mapped != "" && mapped != d.EventKey:
					d.Status, d.Reason, d.Signal, d.Intent = Invalidated, "record_alias", nil, nil
					if !create && invalid == 0 && oldSignal != "" {
						d.Invalidates = append(d.Invalidates, oldSignal)
					}
					if err := tx.QueryRowContext(ctx, "SELECT signal_id,invalidated FROM m06_identity WHERE event_key=?", mapped).Scan(&oldSignal, &invalid); err != nil {
						return err
					}
					if invalid == 0 && oldSignal != "" {
						d.Invalidates = append(d.Invalidates, oldSignal)
					}
					if _, err := tx.ExecContext(ctx, "UPDATE m06_identity SET invalidated=1 WHERE event_key=? OR event_key=?", mapped, d.EventKey); err != nil {
						return err
					}
				case !create && oldDigest == digest:
					d.Status, d.Reason, d.Signal, d.Intent = Duplicate, "already_seen", nil, nil
				case !create:
					d.Status, d.Reason, d.Signal, d.Intent = Invalidated, "revision_or_identity_conflict", nil, nil
					if invalid == 0 && oldSignal != "" {
						d.Invalidates = append(d.Invalidates, oldSignal)
					}
					if _, err := tx.ExecContext(ctx, "UPDATE m06_identity SET invalidated=1 WHERE event_key=?", d.EventKey); err != nil {
						return err
					}
				}
			}
			b, err := json.Marshal(d)
			if err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, "INSERT INTO m06_decision VALUES(?,?,?)", item.Seq, inputDigest, string(b)); err != nil {
				return err
			}
			if create {
				id := ""
				if d.Signal != nil {
					id = d.Signal.ID
				}
				if _, err = tx.ExecContext(ctx, "INSERT INTO m06_identity(event_key,event_digest,signal_id,first_seq,invalidated) VALUES(?,?,?,?,?)",
					d.EventKey, digest, id, item.Seq, d.Status == Invalidated || e.Revoked); err != nil {
					return err
				}
			}
			if trusted && mapped == "" {
				if _, err := tx.ExecContext(ctx, "INSERT INTO m06_record(record_key,event_key) VALUES(?,?)", rec, d.EventKey); err != nil {
					return err
				}
			}
			cursor, lastTime = item.Seq, now
		}
		if lastTime.IsZero() {
			return fmt.Errorf("missing journal watermark")
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m06_meta SET cursor=?,last_at=? WHERE id=1", cursor, lastTime.Format(time.RFC3339Nano)); err != nil {
			return err
		}
		committed = cursor
		return nil
	})
	if err != nil {
		return 0, err
	}
	return committed, nil
}

// Read is an immutable, bounded decision feed including rejected, duplicate,
// expired and invalidation rows. A downstream consumer persists its own cursor
// only after a successful idempotent delivery; replay never produces alerts.
func (j *Journal) Read(ctx context.Context, after int64, limit int) ([]Decision, error) {
	if after < 0 || limit < 1 || limit > MaxPage {
		return nil, fmt.Errorf("invalid pagination")
	}
	out := []Decision{}
	err := j.db.Query(ctx, func(c *sql.Conn) error {
		var cursor int64
		if err := c.QueryRowContext(ctx, "SELECT cursor FROM m06_meta WHERE id=1").Scan(&cursor); err != nil {
			return err
		}
		if after > cursor {
			return fmt.Errorf("cursor beyond journal: %w", domain.ErrGap)
		}
		rows, err := c.QueryContext(ctx, "SELECT payload FROM m06_decision WHERE seq>? ORDER BY seq LIMIT ?", after, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw string
			var d Decision
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			if err := json.Unmarshal([]byte(raw), &d); err != nil {
				return err
			}
			out = append(out, d)
		}
		return rows.Err()
	})
	return out, err
}

// CurrentAlert suppresses already invalidated/expired alerts at read time.
// There is no transaction spanning M06 and M08. A later correction must still
// be consumed via Read, and M08's stable key must deduplicate retries.
func (j *Journal) CurrentAlert(ctx context.Context, seq int64, now time.Time) (Alert, bool, error) {
	var result Alert
	var ok bool
	err := j.db.Query(ctx, func(c *sql.Conn) error {
		var raw string
		var invalid int
		err := c.QueryRowContext(ctx, "SELECT d.payload,i.invalidated FROM m06_decision d JOIN m06_identity i ON i.first_seq=d.seq WHERE d.seq=?", seq).Scan(&raw, &invalid)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var d Decision
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			return err
		}
		if invalid == 0 {
			result, ok = d.Alert(now.UTC())
		}
		return nil
	})
	return result, ok, err
}

// PublicationPage is produced by a trusted in-process adapter; Ready=false
// means no authorized publication, not an empty successful stream. The
// adapter must provide stable contiguous sequence numbers and point-in-time
// membership/authorization, including revocations. No adapter to a private
// M03/M04 report or public HTTP input is provided by this module.
type PublicationPage struct {
	Stream string
	Ready  bool
	Items  []Item
}

type LiveFeed interface {
	ReadPage(ctx context.Context, stream string, after int64, limit int) (PublicationPage, error)
}

// PumpLive performs one bounded ingestion cycle. M08 owns scheduling, retry
// and transport; it must not advance the source cursor separately. A ready
// empty page is a successful idle cycle; missing approval is not_ready.
func (j *Journal) PumpLive(ctx context.Context, feed LiveFeed, clock domain.Clock) (int64, error) {
	if j.config.Mode != Live || feed == nil || clock == nil {
		return 0, domain.ErrNotReady
	}
	after, err := j.Cursor(ctx)
	if err != nil {
		return 0, err
	}
	page, err := feed.ReadPage(ctx, j.config.Stream, after, MaxPage)
	if err != nil {
		return after, err
	}
	if !page.Ready {
		return after, domain.ErrNotReady
	}
	if page.Stream != j.config.Stream || len(page.Items) > MaxPage {
		return after, fmt.Errorf("unexpected publication stream/page: %w", domain.ErrConflict)
	}
	if len(page.Items) == 0 {
		return after, nil
	}
	return j.Apply(ctx, after, page.Items, clock)
}
