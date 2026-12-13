// Package legacy inspects offline database copies, never migrates or opens them writable.
package legacy

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	_ "modernc.org/sqlite"
)

type Column struct {
	Name       string
	Type       string
	NotNull    bool
	PrimaryKey int
}

type Table struct {
	Name        string
	Class       string
	Rows        int64
	Columns     []Column
	Indexes     []string
	InvalidJSON map[string]int64
}

type Report struct {
	SHA256               string
	Bytes                int64
	UserVersion          int
	ApplicationID        int
	IntegrityOK          bool
	ForeignKeyViolations int64
	Tables               []Table
	Views                []string
}

var ErrSidecar = errors.New("SQLite sidecar exists: stop writers and obtain a clean standalone snapshot")

func cleanPath(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("empty database path")
	}
	p, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(p)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() < 100 {
		return "", fmt.Errorf("not a standalone SQLite file")
	}
	for _, ext := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(p + ext); err == nil {
			return "", ErrSidecar
		} else if !os.IsNotExist(err) {
			return "", err
		}
	}
	return p, nil
}

func fingerprint(ctx context.Context, path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 256*1024)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}
		n, err := f.Read(buf)
		if n > 0 {
			h.Write(buf[:n])
			total += int64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", 0, err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), total, nil
}

// inspect requires a quiescent standalone copy. immutable disables SQLite's
// sidecar creation and locks; the caller MUST keep all writers stopped.
func inspect(ctx context.Context, path string, fn func(*sql.DB, string, int64) error) error {
	p, err := cleanPath(path)
	if err != nil {
		return err
	}
	hash, size, err := fingerprint(ctx, p)
	if err != nil {
		return err
	}
	slash := filepath.ToSlash(p)
	if runtime.GOOS == "windows" && !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	u := url.URL{Scheme: "file", Path: slash}
	u.RawQuery = "mode=ro&immutable=1&_pragma=query_only(1)&_pragma=trusted_schema(0)"
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	err = fn(db, hash, size)
	closeErr := db.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if _, err := cleanPath(p); err != nil {
		return err
	}
	after, n, err := fingerprint(ctx, p)
	if err != nil {
		return err
	}
	if after != hash || n != size {
		return fmt.Errorf("source changed during inspection")
	}
	return nil
}

func ident(s string) string { return "\"" + strings.ReplaceAll(s, "\"", "\"\"") + "\"" }

func Classify(name string) string {
	switch name {
	case "trader_snapshots", "trader_detail_snapshots", "positions", "position_revisions", "copier_snapshots", "order_observations", "order_boundary_checks", "order_boundary_additions", "radar_responses", "radar_records", "radar_observations", "smart_money_snapshots":
		return "source_evidence"
	case "traders", "trader_sources", "identity_link_events", "ranking_publications", "collection_runs", "position_run_items", "copier_pages", "order_pages", "order_fingerprints", "order_repair_attempts":
		return "identity_or_provenance"
	case "ranking_events", "exit_investigations", "research_review_runs", "research_score_history", "realtime_events", "realtime_state", "realtime_processed_runs", "monitor_position_checkpoints", "research_positions", "research_trade_groups", "research_reported_positions", "research_lifecycles", "research_metrics", "research_profiles":
		return "derived_recompute"
	case "scheduler_jobs", "scheduler_attempts", "bootstrap_runs", "bootstrap_tasks", "collection_plan_tasks", "pool_memberships", "monitor_favorites", "monitor_follow_review", "monitor_collection_control", "monitor_review_control", "monitor_ranking_settings", "monitor_observation_pool", "monitor_manual_jobs", "research_jobs", "monitor_trade_notices":
		return "system_reconcile"
	default:
		return "unknown_review"
	}
}

func Audit(ctx context.Context, path string) (Report, error) {
	var out Report
	err := inspect(ctx, path, func(db *sql.DB, hash string, size int64) error {
		out.SHA256, out.Bytes = hash, size
		if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&out.UserVersion); err != nil {
			return err
		}
		if err := db.QueryRowContext(ctx, "PRAGMA application_id").Scan(&out.ApplicationID); err != nil {
			return err
		}
		rows, err := db.QueryContext(ctx, "PRAGMA integrity_check")
		if err != nil {
			return err
		}
		out.IntegrityOK = true
		seen := false
		for rows.Next() {
			var status string
			if err := rows.Scan(&status); err != nil {
				rows.Close()
				return err
			}
			seen = true
			out.IntegrityOK = out.IntegrityOK && status == "ok"
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		out.IntegrityOK = seen && out.IntegrityOK
		if !out.IntegrityOK {
			return fmt.Errorf("database integrity check failed")
		}
		rows, err = db.QueryContext(ctx, "PRAGMA foreign_key_check")
		if err != nil {
			return err
		}
		for rows.Next() {
			out.ForeignKeyViolations++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		// table_list identifies shadow and virtual tables; never execute untrusted views.
		rows, err = db.QueryContext(ctx, "SELECT name,type FROM pragma_table_list WHERE schema='main' AND name NOT LIKE 'sqlite_%' ORDER BY name")
		if err != nil {
			return err
		}
		for rows.Next() {
			var name, kind string
			if err := rows.Scan(&name, &kind); err != nil {
				rows.Close()
				return err
			}
			switch kind {
			case "table":
				out.Tables = append(out.Tables, Table{Name: name, Class: Classify(name)})
			case "view":
				out.Views = append(out.Views, name)
			default:
				rows.Close()
				return fmt.Errorf("unsupported table kind %s: %s", kind, name)
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for i := range out.Tables {
			if err := inspectTable(ctx, db, &out.Tables[i]); err != nil {
				return fmt.Errorf("table %s: %w", out.Tables[i].Name, err)
			}
		}
		return nil
	})
	if err != nil {
		return Report{}, err
	}
	return out, nil
}

func inspectTable(ctx context.Context, db *sql.DB, t *Table) error {
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+ident(t.Name)).Scan(&t.Rows); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, "SELECT name,type,[notnull],pk FROM pragma_table_xinfo(?) ORDER BY cid", t.Name)
	if err != nil {
		return err
	}
	for rows.Next() {
		var c Column
		if err := rows.Scan(&c.Name, &c.Type, &c.NotNull, &c.PrimaryKey); err != nil {
			rows.Close()
			return err
		}
		t.Columns = append(t.Columns, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	rows, err = db.QueryContext(ctx, "SELECT name FROM pragma_index_list(?) ORDER BY name", t.Name)
	if err != nil {
		return err
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		t.Indexes = append(t.Indexes, name)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, c := range t.Columns {
		switch c.Name {
		case "raw_json", "raw_page_json", "canonical_json":
			q := ident(c.Name)
			var invalid int64
			if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+ident(t.Name)+" WHERE "+q+" IS NULL OR NOT json_valid("+q+")").Scan(&invalid); err != nil {
				return err
			}
			if t.InvalidJSON == nil {
				t.InvalidJSON = map[string]int64{}
			}
			t.InvalidJSON[c.Name] = invalid
		}
	}
	return nil
}

// Backup copies a clean, offline SQLite file byte-for-byte and verifies both
// source stability and destination integrity. Never overwrites an existing path.
func Backup(ctx context.Context, source, destination string) (Report, error) {
	if destination == "" {
		return Report{}, fmt.Errorf("empty backup destination")
	}
	before, err := Audit(ctx, source)
	if err != nil {
		return Report{}, err
	}
	if before.ForeignKeyViolations != 0 {
		return Report{}, fmt.Errorf("source has foreign key violations")
	}
	p, err := cleanPath(source)
	if err != nil {
		return Report{}, err
	}
	dst, err := filepath.Abs(destination)
	if err != nil {
		return Report{}, err
	}
	dir, err := os.MkdirTemp(filepath.Dir(dst), ".gotrade-snapshot-")
	if err != nil {
		return Report{}, err
	}
	defer os.RemoveAll(dir)
	tmp := filepath.Join(dir, "backup.db")
	in, err := os.Open(p)
	if err != nil {
		return Report{}, err
	}
	defer in.Close()
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return Report{}, err
	}
	_, err = io.Copy(f, &contextReader{ctx, in})
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return Report{}, err
	}
	if closeErr != nil {
		return Report{}, closeErr
	}
	after, err := Audit(ctx, tmp)
	if err != nil {
		return Report{}, err
	}
	if after.SHA256 != before.SHA256 || after.Bytes != before.Bytes {
		return Report{}, fmt.Errorf("backup fingerprint mismatch")
	}
	if _, err := cleanPath(p); err != nil {
		return Report{}, err
	}
	hash, size, err := fingerprint(ctx, p)
	if err != nil {
		return Report{}, err
	}
	if hash != before.SHA256 || size != before.Bytes {
		return Report{}, fmt.Errorf("source changed during backup")
	}
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	if err := os.Link(tmp, dst); err != nil {
		return Report{}, err
	}
	return after, nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}
