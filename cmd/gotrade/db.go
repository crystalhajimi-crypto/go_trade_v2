package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/scheduler"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

// Database administration is explicitly invoked, never part of default startup.
func runDB(parent context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-help" || args[0] == "--help" {
		fmt.Fprintln(stdout, "db init|check|recover <path>; db backup|restore <source> <new-destination>")
		return 0
	}
	want := 2
	switch args[0] {
	case "backup", "restore":
		want = 3
	case "init", "check", "recover":
	default:
		fmt.Fprintln(stderr, "unknown database command")
		return 2
	}
	if len(args) != want {
		fmt.Fprintln(stderr, "invalid database arguments")
		return 2
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
	defer cancel()
	if err := dbCommand(ctx, args, stdout); err != nil {
		fmt.Fprintf(stderr, "database command failed: %v\n", err)
		return 1
	}
	return 0
}

func dbCommand(ctx context.Context, args []string, stdout io.Writer) (err error) {
	if args[0] == "restore" {
		if err := storage.Restore(ctx, args[1], args[2]); err != nil {
			return err
		}
		fmt.Fprintln(stdout, "database restored to new path")
		return nil
	}
	var db *storage.DB
	if args[0] == "init" {
		db, err = storage.Create(ctx, args[1])
	} else {
		db, err = storage.Open(ctx, args[1])
	}
	if err != nil {
		return err
	}
	defer func() {
		if e := db.Close(); err == nil {
			err = e
		}
	}()
	switch args[0] {
	case "init", "check":
		if err := db.Check(ctx); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "database valid: schema=%d\n", storage.SchemaVersion)
	case "backup":
		if err := db.Backup(ctx, args[2]); err != nil {
			return err
		}
		fmt.Fprintln(stdout, "database backup created")
	case "recover":
		s := scheduler.New(db, domain.RealClock{})
		n, err := s.RecoverExpired(ctx, 1000)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "expired tasks recovered: %d (batch limit 1000; rerun if needed)\n", n)
	}
	return nil
}
