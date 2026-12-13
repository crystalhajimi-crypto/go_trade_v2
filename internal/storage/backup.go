package storage

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
)

// Backup creates a consistent SQLite snapshot including committed WAL data.
// VACUUM INTO never copies live sidecar files. Destination must not exist.
func (d *DB) Backup(ctx context.Context, destination string) error {
	return snapshot(ctx, d.db, destination)
}

// Restore validates a V2 backup and creates a separate NEW database. Never
// overwrite a live DB; stop all workers before switching to the restored copy.
func Restore(ctx context.Context, source, destination string) error {
	p, err := filepath.Abs(source)
	if err != nil || source == "" {
		return fmt.Errorf("invalid backup source")
	}
	db, err := connect(ctx, p, "ro")
	if err != nil {
		return err
	}
	defer db.Close()
	if err := verifySnapshot(ctx, db); err != nil {
		return err
	}
	return snapshot(ctx, db, destination)
}

func verifySnapshot(ctx context.Context, db *sql.DB) error {
	var id, version, count int
	if err := db.QueryRowContext(ctx, "PRAGMA application_id").Scan(&id); err != nil {
		return err
	}
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if id != applicationID || version != SchemaVersion {
		return ErrNotGoTrade
	}
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM schema_migrations").Scan(&count); err != nil {
		return err
	}
	if count != version {
		return fmt.Errorf("migration history mismatch")
	}
	for _, m := range migrations {
		var digest string
		if err := db.QueryRowContext(ctx, "SELECT checksum FROM schema_migrations WHERE version=?", m.version).Scan(&digest); err != nil {
			return err
		}
		if digest != checksum(m.sql) {
			return fmt.Errorf("migration checksum mismatch")
		}
	}
	return integrity(ctx, db)
}

func snapshot(ctx context.Context, db *sql.DB, destination string) error {
	if destination == "" {
		return fmt.Errorf("empty snapshot destination")
	}
	p, err := filepath.Abs(destination)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(p); !os.IsNotExist(err) {
		if err == nil {
			return fmt.Errorf("destination already exists")
		}
		return err
	}
	dir, err := os.MkdirTemp(filepath.Dir(p), ".gotrade-snapshot-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	tmp := filepath.Join(dir, "snapshot.db")
	if _, err := db.ExecContext(ctx, "VACUUM INTO ?", tmp); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0600); err != nil {
		return err
	}
	check, err := connect(ctx, tmp, "ro")
	if err != nil {
		return err
	}
	err = verifySnapshot(ctx, check)
	closeErr := check.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	f, err := os.OpenFile(tmp, os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	err = f.Sync()
	closeErr = f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// A same-filesystem hard link publishes without replacing an existing file,
	// even if another process creates the destination after the initial check.
	// Unsupported filesystems fail safely rather than falling back to overwrite.
	return os.Link(tmp, p)
}
