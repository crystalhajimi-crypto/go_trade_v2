package m08

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

// This database belongs exclusively to M08. Never point it at a collector
// runtime, research database, or legacy database.
type Store struct{ db *storage.DB }

func OpenStore(ctx context.Context, path string) (*Store, error) {
	var db *storage.DB
	var err error
	if _, e := os.Stat(path); errors.Is(e, os.ErrNotExist) {
		db, err = storage.Create(ctx, path)
		if err == nil {
			err = db.Write(ctx, func(tx *sql.Tx) error {
				_, e := tx.ExecContext(ctx, `CREATE TABLE m08_meta(version INTEGER NOT NULL CHECK(version=1));
INSERT INTO m08_meta VALUES(1);
CREATE TABLE m08_event(seq INTEGER PRIMARY KEY AUTOINCREMENT,event_key TEXT UNIQUE NOT NULL,kind TEXT NOT NULL,created TEXT NOT NULL,payload TEXT NOT NULL,read_at TEXT);
CREATE TABLE m08_command(id TEXT PRIMARY KEY,action TEXT NOT NULL,target TEXT NOT NULL,state TEXT NOT NULL,created TEXT NOT NULL,updated TEXT NOT NULL);
CREATE TABLE m08_cursor(source TEXT PRIMARY KEY, last_id INTEGER NOT NULL);`)
				return e
			})
		}
	} else if e != nil {
		return nil, e
	} else {
		// Probe read-only before invoking M00's writable Open.
		abs, e := filepath.Abs(path)
		if e != nil {
			return nil, e
		}
		name := filepath.ToSlash(abs)
		if runtime.GOOS == "windows" && !strings.HasPrefix(name, "/") {
			name = "/" + name
		}
		uri := url.URL{Scheme: "file", Path: name, RawQuery: "mode=ro"}
		probe, e := sql.Open("sqlite", uri.String())
		if e != nil {
			return nil, e
		}
		var version int
		e = probe.QueryRowContext(ctx, "SELECT version FROM m08_meta").Scan(&version)
		probe.Close()
		if e != nil || version != 1 {
			return nil, fmt.Errorf("not an M08 state database")
		}
		db, err = storage.Open(ctx, path)
	}
	if err != nil {
		if db != nil {
			db.Close()
		}
		return nil, err
	}
	s := &Store{db}
	// Do not automatically replay an uncertain live command after a crash.
	err = db.Write(ctx, func(tx *sql.Tx) error {
		_, e := tx.ExecContext(ctx, "UPDATE m08_command SET state='interrupted',updated=? WHERE state IN ('queued','running')", stamp())
		return e
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}
func (s *Store) Close() error { return s.db.Close() }
func stamp() string           { return time.Now().UTC().Format(time.RFC3339Nano) }

type Event struct {
	Seq     int64           `json:"seq"`
	Key     string          `json:"key"`
	Kind    string          `json:"kind"`
	Created string          `json:"created_at"`
	Payload json.RawMessage `json:"payload"`
	ReadAt  *string         `json:"read_at"`
}

func insertEvent(ctx context.Context, tx *sql.Tx, key, kind string, payload []byte) error {
	if key == "" || len(key) > 512 || len(payload) > 65536 || !json.Valid(payload) {
		return fmt.Errorf("invalid event")
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO m08_event(event_key,kind,created,payload) VALUES(?,?,?,?) ON CONFLICT(event_key) DO NOTHING", key, kind, stamp(), string(payload))
	if err != nil {
		return err
	}
	var oldKind, oldPayload string
	if err = tx.QueryRowContext(ctx, "SELECT kind,payload FROM m08_event WHERE event_key=?", key).Scan(&oldKind, &oldPayload); err != nil {
		return err
	}
	if oldKind != kind || oldPayload != string(payload) {
		return fmt.Errorf("event identity conflict")
	}
	return nil
}
func (s *Store) Publish(ctx context.Context, key, kind string, payload any) error {
	b, e := json.Marshal(payload)
	if e != nil {
		return e
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error { return insertEvent(ctx, tx, key, kind, b) })
}

// PublishTrade only accepts an upstream-approved live signal. No API endpoint
// can fabricate approval, and historical replay cannot generate live alerts.
type TradeSignal struct {
	ID               string    `json:"id"`
	Instrument       string    `json:"instrument"`
	Action           string    `json:"action"`
	AvailableAt      time.Time `json:"available_at"`
	ObservedAt       time.Time `json:"observed_at"`
	EvidenceIDs      []string  `json:"evidence_ids"`
	EventAt          time.Time `json:"event_at"`
	ExpiresAt        time.Time `json:"expires_at"`
	DecisionEligible bool      `json:"decision_eligible"`
	Live             bool      `json:"live"`
	Version          string    `json:"version"`
}

func (s *Store) PublishTrade(ctx context.Context, v TradeSignal, now time.Time) error {
	if !v.Live || !v.DecisionEligible || v.ID == "" || v.Instrument == "" || v.Version == "" || len(v.EvidenceIDs) == 0 || v.ObservedAt.IsZero() || v.EventAt.IsZero() || v.AvailableAt.IsZero() || v.EventAt.After(v.ObservedAt) || v.ObservedAt.After(v.AvailableAt) || v.AvailableAt.After(now) || !v.ExpiresAt.After(now) {
		return fmt.Errorf("signal not eligible")
	}
	for _, id := range v.EvidenceIDs {
		if id == "" {
			return fmt.Errorf("missing signal evidence")
		}
	}
	switch v.Action {
	case "open_long", "open_short", "add_long", "add_short", "reduce_long", "reduce_short", "close_long", "close_short":
	default:
		return fmt.Errorf("invalid signal action")
	}
	return s.Publish(ctx, "trade:"+v.ID, "trade_alert", v)
}
func (s *Store) Events(ctx context.Context, after int64, limit int) ([]Event, error) {
	out := []Event{}
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		rows, e := c.QueryContext(ctx, "SELECT seq,event_key,kind,created,payload,read_at FROM m08_event WHERE seq>? ORDER BY seq LIMIT ?", after, limit)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var v Event
			var p string
			if e = rows.Scan(&v.Seq, &v.Key, &v.Kind, &v.Created, &p, &v.ReadAt); e != nil {
				return e
			}
			v.Payload = json.RawMessage(p)
			out = append(out, v)
		}
		return rows.Err()
	})
	return out, err
}
func (s *Store) MarkRead(ctx context.Context, seq int64) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		r, e := tx.ExecContext(ctx, "UPDATE m08_event SET read_at=COALESCE(read_at,?) WHERE seq=?", stamp(), seq)
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil {
			return e
		}
		if n == 0 {
			return sql.ErrNoRows
		}
		return nil
	})
}
func (s *Store) Cursor(ctx context.Context, key string) (int64, error) {
	var n int64
	e := s.db.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT last_id FROM m08_cursor WHERE source=?", key).Scan(&n)
	})
	if errors.Is(e, sql.ErrNoRows) {
		e = nil
	}
	return n, e
}
func (s *Store) Ingest(ctx context.Context, source string, after int64, events []Lifecycle) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		var cur int64
		e := tx.QueryRowContext(ctx, "SELECT last_id FROM m08_cursor WHERE source=?", source).Scan(&cur)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if cur != after {
			return fmt.Errorf("cursor changed")
		}
		for _, v := range events {
			if v.ID <= cur {
				return fmt.Errorf("unordered upstream event")
			}
			b, e := json.Marshal(map[string]any{"source": v.Source, "trader_id": opaque(v.Source, v.SourceID), "kind": v.Kind, "at_ms": v.AtMS, "before": v.Before, "after": v.After})
			if e != nil {
				return e
			}
			if e = insertEvent(ctx, tx, fmt.Sprintf("lifecycle:%s:%d", source, v.ID), "trader_lifecycle", b); e != nil {
				return e
			}
			cur = v.ID
		}
		_, e = tx.ExecContext(ctx, "INSERT INTO m08_cursor(source,last_id) VALUES(?,?) ON CONFLICT(source) DO UPDATE SET last_id=excluded.last_id", source, cur)
		return e
	})
}

type Command struct {
	ID      string `json:"id"`
	Action  string `json:"action"`
	Target  string `json:"target"`
	State   string `json:"state"`
	Created string `json:"created_at"`
	Updated string `json:"updated_at"`
}

func (s *Store) Claim(ctx context.Context, id, action, target string) (Command, bool, error) {
	v := Command{ID: id, Action: action, Target: target, State: "queued", Created: stamp(), Updated: stamp()}
	fresh := false
	e := s.db.Write(ctx, func(tx *sql.Tx) error {
		r, e := tx.ExecContext(ctx, "INSERT INTO m08_command VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING", v.ID, v.Action, v.Target, v.State, v.Created, v.Updated)
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil {
			return e
		}
		fresh = n == 1
		if e = tx.QueryRowContext(ctx, "SELECT id,action,target,state,created,updated FROM m08_command WHERE id=?", id).Scan(&v.ID, &v.Action, &v.Target, &v.State, &v.Created, &v.Updated); e != nil {
			return e
		}
		if v.Action != action || v.Target != target {
			return fmt.Errorf("command identity conflict")
		}
		return nil
	})
	return v, fresh, e
}
func (s *Store) State(ctx context.Context, id, state string) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		_, e := tx.ExecContext(ctx, "UPDATE m08_command SET state=?,updated=? WHERE id=?", state, stamp(), id)
		return e
	})
}
func (s *Store) Command(ctx context.Context, id string) (Command, error) {
	var v Command
	e := s.db.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT id,action,target,state,created,updated FROM m08_command WHERE id=?", id).Scan(&v.ID, &v.Action, &v.Target, &v.State, &v.Created, &v.Updated)
	})
	return v, e
}

func (s *Store) MaxSeq(ctx context.Context) (int64, error) {
	var n int64
	e := s.db.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq),0) FROM m08_event").Scan(&n)
	})
	return n, e
}
func (s *Store) Finish(ctx context.Context, id, state string) error {
	b, e := json.Marshal(map[string]string{"id": id, "state": state})
	if e != nil {
		return e
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		if _, e := tx.ExecContext(ctx, "UPDATE m08_command SET state=?,updated=? WHERE id=?", state, stamp(), id); e != nil {
			return e
		}
		return insertEvent(ctx, tx, "command:"+id, "command_state", b)
	})
}
