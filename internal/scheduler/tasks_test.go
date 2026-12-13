package scheduler

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

func TestTaskRecoveryAndAtomicPage(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "tasks.db")
	db, err := storage.Create(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	clock, err := domain.NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	s := New(db, clock)
	if err := s.Create(ctx, "job", "source:ranking", 3); err != nil {
		t.Fatal(err)
	}
	if err := s.Create(ctx, "job", "source:ranking", 4); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	if err := s.Create(ctx, "job", "source:ranking", 3); err != nil {
		t.Fatal(err)
	}
	l, err := s.Acquire(ctx, "job", "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Reserve(ctx, l, 2); err != nil {
		t.Fatal(err)
	}
	if err := s.Reserve(ctx, l, 2); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
	cursor, watermark := "page2", int64(100)
	p := Page{OperationID: "page1", PayloadSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("payload"))), NextCursor: &cursor, Watermark: &watermark}
	injected := errors.New("injected failure")
	write := func(tx *sql.Tx) error {
		return storage.AppendAudit(ctx, tx, clock.Now().UnixMilli(), "worker", "evidence.write", "job")
	}
	if err := s.CommitPage(ctx, l, p, func(tx *sql.Tx) error {
		if err := write(tx); err != nil {
			return err
		}
		return injected
	}); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	task, err := s.Get(ctx, "job")
	if err != nil || task.Cursor != nil || task.Watermark != nil || task.BudgetUsed != 2 {
		t.Fatal(task, err)
	}
	if err := s.CommitPage(ctx, l, p, write); err != nil {
		t.Fatal(err)
	}
	if err := s.CommitPage(ctx, l, p, func(*sql.Tx) error { return injected }); err != nil {
		t.Fatal("repeated page ran callback", err)
	}
	conflict := p
	conflict.PayloadSHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte("changed")))
	if err := s.CommitPage(ctx, l, conflict, write); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	events, err := db.AuditAfter(ctx, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, e := range events {
		if e.Action == "evidence.write" {
			count++
		}
	}
	if count != 1 {
		t.Fatal("atomic evidence count", count)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := storage.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	s = New(db2, clock)
	if n, err := s.RecoverExpired(ctx, 10); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if err := clock.Advance(time.Minute); err != nil {
		t.Fatal(err)
	}
	if n, err := s.RecoverExpired(ctx, 10); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	next, err := s.Acquire(ctx, "job", "worker", time.Minute)
	if err != nil || next.Generation <= l.Generation {
		t.Fatal(next, err)
	}
	if err := s.Reserve(ctx, l, 1); !errors.Is(err, ErrLease) {
		t.Fatal(err)
	}
	if err := s.CommitPage(ctx, l, p, write); !errors.Is(err, ErrLease) {
		t.Fatal(err)
	}
	task, err = s.Get(ctx, "job")
	if err != nil || task.BudgetUsed != 2 || task.Cursor == nil || *task.Cursor != cursor || task.Watermark == nil || *task.Watermark != watermark {
		t.Fatal(task, err)
	}
	if err := s.Reserve(ctx, next, 1); err != nil {
		t.Fatal(err)
	}
	if err := s.Release(ctx, next, Paused, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Resume(ctx, "job"); err != nil {
		t.Fatal(err)
	}
	final, err := s.Acquire(ctx, "job", "worker", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Reserve(ctx, final, 1); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
	if err := s.Release(ctx, final, Succeeded, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Acquire(ctx, "job", "worker", time.Minute); !errors.Is(err, ErrState) {
		t.Fatal(err)
	}
}

func TestConcurrentAcquireAndRetry(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "concurrent.db")
	a, err := storage.Create(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := storage.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	clock, err := domain.NewManualClock(time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	x, y := New(a, clock), New(b, clock)
	if err := x.Create(ctx, "job", "test", 10); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	type result struct {
		l Lease
		e error
	}
	ch := make(chan result, 2)
	for i, s := range []*Store{x, y} {
		wg.Add(1)
		go func(i int, s *Store) {
			defer wg.Done()
			l, e := s.Acquire(ctx, "job", fmt.Sprintf("worker%d", i), time.Minute)
			ch <- result{l, e}
		}(i, s)
	}
	wg.Wait()
	close(ch)
	var winner Lease
	count := 0
	for res := range ch {
		if res.e == nil {
			winner = res.l
			count++
		} else if !errors.Is(res.e, ErrState) {
			t.Fatal(res.e)
		}
	}
	if count != 1 {
		t.Fatal("lease winners", count)
	}
	if err := x.Renew(ctx, winner, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	retry := clock.Now().Add(time.Minute)
	if err := x.Release(ctx, winner, Pending, &retry); err != nil {
		t.Fatal(err)
	}
	if _, err := y.Acquire(ctx, "job", "retry", time.Minute); !errors.Is(err, ErrState) {
		t.Fatal(err)
	}
	if err := clock.Advance(time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := y.Acquire(ctx, "job", "retry", time.Minute); err != nil {
		t.Fatal(err)
	}
}

func TestCrashRecovery(t *testing.T) {
	ctx := context.Background()
	if path := os.Getenv("GOTRADE_TEST_CRASH_DB"); path != "" {
		db, err := storage.Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		clock, err := domain.NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		s := New(db, clock)
		l, err := s.Acquire(ctx, "crash-job", "child", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Reserve(ctx, l, 2); err != nil {
			t.Fatal(err)
		}
		cursor := "next"
		page := Page{OperationID: "before-crash", PayloadSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("evidence"))), NextCursor: &cursor}
		if err := s.CommitPage(ctx, l, page, func(tx *sql.Tx) error {
			return storage.AppendAudit(ctx, tx, clock.Now().UnixMilli(), "child", "evidence.write", "crash-job")
		}); err != nil {
			t.Fatal(err)
		}
		os.Exit(23) // deliberately bypass all cleanup
	}
	path := filepath.Join(t.TempDir(), "crash.db")
	db, err := storage.Create(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	clock, err := domain.NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	s := New(db, clock)
	if err := s.Create(ctx, "crash-job", "test", 3); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashRecovery$")
	cmd.Env = append(os.Environ(), "GOTRADE_TEST_CRASH_DB="+path)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 23 {
		t.Fatalf("unexpected child exit %v: %s", err, out)
	}
	reopened, err := storage.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	s = New(reopened, clock)
	task, err := s.Get(ctx, "crash-job")
	if err != nil || task.Status != Running || task.BudgetUsed != 2 || task.Cursor == nil || *task.Cursor != "next" {
		t.Fatal(task, err)
	}
	if err := clock.Advance(time.Minute); err != nil {
		t.Fatal(err)
	}
	if n, err := s.RecoverExpired(ctx, 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	l, err := s.Acquire(ctx, "crash-job", "parent", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Reserve(ctx, l, 2); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
	if err := reopened.Check(ctx); err != nil {
		t.Fatal(err)
	}
}
