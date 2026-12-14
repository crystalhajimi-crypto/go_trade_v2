package storage

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestStorage(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "new # 数据.db")
	d, err := Create(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if _, err := Create(ctx, path); err == nil {
		t.Fatal("overwrite allowed")
	}
	if err := d.Write(ctx, func(tx *sql.Tx) error {
		return AppendAudit(ctx, tx, 1, "test", "test.write", "sample")
	}); err != nil {
		t.Fatal(err)
	}
	fail := errors.New("injected rollback")
	if err := d.Write(ctx, func(tx *sql.Tx) error {
		if err := AppendAudit(ctx, tx, 2, "test", "test.rollback", "sample"); err != nil {
			return err
		}
		return fail
	}); !errors.Is(err, fail) {
		t.Fatal(err)
	}
	events, err := d.AuditAfter(ctx, 0, 1)
	if err != nil || len(events) != 1 || events[0].Action != "test.write" {
		t.Fatal(events, err)
	}
	if more, err := d.AuditAfter(ctx, events[0].ID, 10); err != nil || len(more) != 0 {
		t.Fatal(more, err)
	}
	if err := d.Check(ctx); err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(dir, "backup.db")
	if err := d.Backup(ctx, backup); err != nil {
		t.Fatal(err)
	}
	if err := d.Backup(ctx, backup); err == nil {
		t.Fatal("backup overwrite allowed")
	}
	restored := filepath.Join(dir, "restored.db")
	if err := Restore(ctx, backup, restored); err != nil {
		t.Fatal(err)
	}
	if err := Restore(ctx, backup, path); err == nil {
		t.Fatal("restore overwrite allowed")
	}
	rd, err := Open(ctx, restored)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	got, err := rd.AuditAfter(ctx, 0, 10)
	if err != nil || len(got) != 1 || got[0] != events[0] {
		t.Fatal(got, err)
	}
	if err := rd.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, filepath.Join(dir, "missing.db")); err == nil {
		t.Fatal("missing database created")
	}
	old := filepath.Join(dir, "old.db")
	legacy, err := sql.Open("sqlite", dsn(old, "rwc"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Exec("CREATE TABLE old_data(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(old)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, old); !errors.Is(err, ErrNotGoTrade) {
		t.Fatal(err)
	}
	after, err := os.ReadFile(old)
	if err != nil || string(before) != string(after) {
		t.Fatal("old database modified", err)
	}
	if err := Restore(ctx, old, filepath.Join(dir, "invalid.db")); !errors.Is(err, ErrNotGoTrade) {
		t.Fatal(err)
	}
}

func TestMigrationRollbackAndVersion(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "new.db")
	d, err := Create(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	bad := append(append([]migration{}, migrations...), migration{2, "CREATE TABLE should_rollback(id INTEGER); INVALID SQL;"})
	if err := d.migrate(ctx, false, bad); err == nil {
		t.Fatal("invalid migration succeeded")
	}
	if err := d.Query(ctx, func(c *sql.Conn) error {
		var count, version int
		if err := c.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return err
		}
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE name='should_rollback'").Scan(&count); err != nil {
			return err
		}
		if version != SchemaVersion || count != 0 {
			t.Fatalf("migration not rolled back: %d %d", version, count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.migrate(ctx, false, migrations); err != nil {
		t.Fatal(err)
	}
	if err := d.migrate(ctx, false, []migration{{1, "changed"}}); err == nil {
		t.Fatal("migration checksum change accepted")
	}
	if err := d.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "PRAGMA user_version=999")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, path); err == nil {
		t.Fatal("future schema accepted")
	}
}

func TestCanceledTransaction(t *testing.T) {
	d, err := Create(context.Background(), filepath.Join(t.TempDir(), "cancel.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err = d.Write(ctx, func(tx *sql.Tx) error {
		if err := AppendAudit(ctx, tx, 1, "test", "cancel", "sample"); err != nil {
			return err
		}
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	got, err := d.AuditAfter(context.Background(), 0, 10)
	if err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
}
