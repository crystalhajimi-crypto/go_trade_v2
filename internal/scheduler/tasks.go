package scheduler

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

type Status string

const (
	Pending   Status = "pending"
	Running   Status = "running"
	Paused    Status = "paused"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Canceled  Status = "canceled"
)

var (
	ErrLease  = errors.New("invalid or expired task lease")
	ErrBudget = errors.New("task budget exhausted")
	ErrState  = errors.New("invalid task state")
)

type Task struct {
	ID, Scope               string
	Status                  Status
	Cursor                  *string
	Watermark               *int64
	BudgetLimit, BudgetUsed int64
	Generation              int64
	Owner                   *string
	LeaseUntilMS, RetryAtMS *int64
	UpdatedAtMS             int64
}

type Lease struct {
	JobID, Owner string
	Generation   int64
}

type Store struct {
	db    *storage.DB
	clock domain.Clock
}

func New(db *storage.DB, clock domain.Clock) *Store {
	return &Store{db: db, clock: clock}
}

func valid(s string) bool {
	return s != "" && len(s) <= 256 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n")
}

const selectTask = "SELECT job_id,scope,status,cursor,watermark,budget_limit,budget_used,generation,owner,lease_until_ms,retry_at_ms,updated_at_ms FROM task_state WHERE job_id=?"

type scanner interface {
	Scan(...any) error
}

func scanTask(row scanner) (Task, error) {
	var t Task
	err := row.Scan(&t.ID, &t.Scope, &t.Status, &t.Cursor, &t.Watermark, &t.BudgetLimit, &t.BudgetUsed, &t.Generation, &t.Owner, &t.LeaseUntilMS, &t.RetryAtMS, &t.UpdatedAtMS)
	return t, err
}

func (s *Store) Get(ctx context.Context, id string) (Task, error) {
	var t Task
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		var err error
		t, err = scanTask(c.QueryRowContext(ctx, selectTask, id))
		return err
	})
	return t, err
}

// Create is idempotent only for the same ID, scope and original budget.
func (s *Store) Create(ctx context.Context, id, scope string, budget int64) error {
	if !valid(id) || !valid(scope) || budget < 0 {
		return fmt.Errorf("invalid task")
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		res, err := tx.ExecContext(ctx, "INSERT INTO task_state(job_id,scope,status,budget_limit,updated_at_ms) VALUES(?,?,'pending',?,?) ON CONFLICT(job_id) DO NOTHING", id, scope, budget, now)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 1 {
			return storage.AppendAudit(ctx, tx, now, "system", "task.create", id)
		}
		t, err := scanTask(tx.QueryRowContext(ctx, selectTask, id))
		if err != nil {
			return err
		}
		if t.Scope != scope || t.BudgetLimit != budget {
			return domain.ErrConflict
		}
		return nil
	})
}

func one(res sql.Result, err error, otherwise error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return otherwise
	}
	return nil
}

// Acquire only leases ready pending tasks. Generation is a fencing token; an
// expired or superseded owner cannot commit a page or change the task.
func (s *Store) Acquire(ctx context.Context, id, owner string, ttl time.Duration) (Lease, error) {
	if !valid(id) || !valid(owner) || ttl < time.Millisecond || ttl > 24*time.Hour {
		return Lease{}, fmt.Errorf("invalid lease")
	}
	var l Lease
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		res, err := tx.ExecContext(ctx, "UPDATE task_state SET status='running',owner=?,generation=generation+1,lease_until_ms=?,retry_at_ms=NULL,updated_at_ms=? WHERE job_id=? AND status='pending' AND (retry_at_ms IS NULL OR retry_at_ms<=?)", owner, now+ttl.Milliseconds(), now, id, now)
		if err := one(res, err, ErrState); err != nil {
			return err
		}
		t, err := scanTask(tx.QueryRowContext(ctx, selectTask, id))
		if err != nil {
			return err
		}
		l = Lease{JobID: id, Owner: owner, Generation: t.Generation}
		return storage.AppendAudit(ctx, tx, now, owner, "task.acquire", id)
	})
	if err != nil {
		return Lease{}, err
	}
	return l, nil
}

func verifyLease(ctx context.Context, tx *sql.Tx, l Lease, now int64) (Task, error) {
	t, err := scanTask(tx.QueryRowContext(ctx, selectTask, l.JobID))
	if err != nil {
		return Task{}, err
	}
	if t.Status != Running || t.Owner == nil || *t.Owner != l.Owner || t.Generation != l.Generation || t.LeaseUntilMS == nil || *t.LeaseUntilMS <= now {
		return Task{}, ErrLease
	}
	return t, nil
}

func (s *Store) Renew(ctx context.Context, l Lease, ttl time.Duration) error {
	if ttl < time.Millisecond || ttl > 24*time.Hour {
		return fmt.Errorf("invalid ttl")
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		t, err := verifyLease(ctx, tx, l, now)
		if err != nil {
			return err
		}
		until := max(*t.LeaseUntilMS, now+ttl.Milliseconds())
		_, err = tx.ExecContext(ctx, "UPDATE task_state SET lease_until_ms=?,updated_at_ms=? WHERE job_id=?", until, now, l.JobID)
		return err
	})
}

// Reserve charges before each external request. Ambiguous outcomes are not
// refunded. This is per-job durable accounting, not a shared venue rate limiter.
func (s *Store) Reserve(ctx context.Context, l Lease, cost int64) error {
	if cost <= 0 {
		return fmt.Errorf("invalid reservation cost")
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		t, err := verifyLease(ctx, tx, l, now)
		if err != nil {
			return err
		}
		if cost > t.BudgetLimit-t.BudgetUsed {
			return ErrBudget
		}
		_, err = tx.ExecContext(ctx, "UPDATE task_state SET budget_used=budget_used+?,updated_at_ms=? WHERE job_id=?", cost, now, l.JobID)
		return err
	})
}

type Page struct {
	OperationID    string
	PayloadSHA256  string
	ExpectedCursor *string
	NextCursor     *string
	Watermark      *int64
}

func sameCursor(a, b *string) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}

// CommitPage commits evidence writes, receipt and progress in ONE DB transaction.
// The callback may only write same-DB evidence, must not do network I/O or
// transaction control. Caller supplies the hash of the actual evidence payload.
// Repeated operation ID + identical content is a no-op; conflicts fail closed.
func (s *Store) CommitPage(ctx context.Context, l Lease, page Page, write func(*sql.Tx) error) error {
	h, err := hex.DecodeString(page.PayloadSHA256)
	if !valid(page.OperationID) || err != nil || len(h) != sha256.Size || write == nil {
		return fmt.Errorf("invalid page")
	}
	for _, c := range []*string{page.ExpectedCursor, page.NextCursor} {
		if c != nil && len(*c) > 65536 {
			return fmt.Errorf("cursor too large")
		}
	}
	if page.Watermark != nil && *page.Watermark < 0 {
		return fmt.Errorf("negative watermark")
	}
	page.PayloadSHA256 = hex.EncodeToString(h)
	encoded, err := json.Marshal(page)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(encoded)
	digest := hex.EncodeToString(sum[:])
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		t, err := verifyLease(ctx, tx, l, now)
		if err != nil {
			return err
		}
		var prior string
		err = tx.QueryRowContext(ctx, "SELECT digest FROM task_receipt WHERE job_id=? AND operation_id=?", l.JobID, page.OperationID).Scan(&prior)
		if err == nil {
			if prior != digest {
				return domain.ErrConflict
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if !sameCursor(t.Cursor, page.ExpectedCursor) {
			return domain.ErrConflict
		}
		if t.Watermark != nil && (page.Watermark == nil || *page.Watermark < *t.Watermark) {
			return domain.ErrConflict
		}
		if err := write(tx); err != nil {
			return err
		}
		now = s.clock.Now().UnixMilli()
		if _, err := verifyLease(ctx, tx, l, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO task_receipt VALUES(?,?,?)", l.JobID, page.OperationID, digest); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE task_state SET cursor=?,watermark=?,updated_at_ms=? WHERE job_id=?", page.NextCursor, page.Watermark, now, l.JobID)
		return err
	})
}

// Release changes a running task at a safe page boundary. Pending means retry;
// terminal states are not automatically resumed. Cursor and budget are preserved.
func (s *Store) Release(ctx context.Context, l Lease, target Status, retryAt *time.Time) error {
	switch target {
	case Pending, Paused, Succeeded, Failed, Canceled:
	default:
		return ErrState
	}
	if retryAt != nil && (target != Pending || retryAt.IsZero()) {
		return ErrState
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		if _, err := verifyLease(ctx, tx, l, now); err != nil {
			return err
		}
		var retry *int64
		if retryAt != nil {
			v := retryAt.UnixMilli()
			retry = &v
		}
		if _, err := tx.ExecContext(ctx, "UPDATE task_state SET status=?,owner=NULL,lease_until_ms=NULL,retry_at_ms=?,updated_at_ms=? WHERE job_id=?", target, retry, now, l.JobID); err != nil {
			return err
		}
		return storage.AppendAudit(ctx, tx, now, l.Owner, "task."+string(target), l.JobID)
	})
}

func (s *Store) Resume(ctx context.Context, id string) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		res, err := tx.ExecContext(ctx, "UPDATE task_state SET status='pending',updated_at_ms=? WHERE job_id=? AND status='paused'", now, id)
		if err := one(res, err, ErrState); err != nil {
			return err
		}
		return storage.AppendAudit(ctx, tx, now, "system", "task.resume", id)
	})
}

// RecoverExpired transitions only expired leases. Active owners are untouched.
// Each batch is bounded; call again if more expired rows remain.
func (s *Store) RecoverExpired(ctx context.Context, limit int) (int, error) {
	if limit < 1 || limit > 1000 {
		return 0, fmt.Errorf("invalid recovery batch size")
	}
	count := 0
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		rows, err := tx.QueryContext(ctx, "SELECT job_id FROM task_state WHERE status='running' AND lease_until_ms<=? ORDER BY lease_until_ms,job_id LIMIT ?", now, limit)
		if err != nil {
			return err
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, "UPDATE task_state SET status='pending',owner=NULL,lease_until_ms=NULL,updated_at_ms=? WHERE job_id=?", now, id); err != nil {
				return err
			}
			if err := storage.AppendAudit(ctx, tx, now, "system", "task.recover", id); err != nil {
				return err
			}
			count++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}
