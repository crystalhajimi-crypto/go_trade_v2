package collector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const (
	jobBudget = Pages + 6
	leaseTTL  = 90 * time.Second
)

type Job struct {
	ID                 string
	State              string
	CreatedMS          int64
	NextPage           int
	FirstTotal         *int
	CommittedPages     int
	IndexedRows        int
	MinCommittedTotal  *int
	MaxCommittedTotal  *int
	LastCommittedTotal *int
	ChangedTotalPages  int // committed pages differing from FirstTotal
	Owner              *string
	Generation         int64
	LeaseUntilMS       *int64
	StopRequested      bool
	Used               int
	Budget             int
	Reason             string
}

type lease struct {
	job        string
	owner      string
	generation int64
}

const jobSelect = `SELECT id,state,created_ms,next_page,first_total,owner,generation,lease_until_ms,
stop_requested,used,budget,reason,
(SELECT count(*) FROM m01_rank_page p WHERE p.job_id=m01_rank_job.id),
(SELECT count(*) FROM m01_rank_item i WHERE i.job_id=m01_rank_job.id),
(SELECT min(p.total) FROM m01_rank_page p WHERE p.job_id=m01_rank_job.id),
(SELECT max(p.total) FROM m01_rank_page p WHERE p.job_id=m01_rank_job.id),
(SELECT p.total FROM m01_rank_page p WHERE p.job_id=m01_rank_job.id ORDER BY p.page DESC LIMIT 1),
(SELECT count(*) FROM m01_rank_page p WHERE p.job_id=m01_rank_job.id AND p.total<>m01_rank_job.first_total)
FROM m01_rank_job`

func scanJob(row scanner) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.State, &j.CreatedMS, &j.NextPage, &j.FirstTotal, &j.Owner, &j.Generation, &j.LeaseUntilMS, &j.StopRequested, &j.Used, &j.Budget, &j.Reason,
		&j.CommittedPages, &j.IndexedRows, &j.MinCommittedTotal, &j.MaxCommittedTotal, &j.LastCommittedTotal, &j.ChangedTotalPages)
	return j, err
}

func (s *Store) Job(ctx context.Context, id string) (Job, error) {
	var j Job
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		var err error
		j, err = scanJob(c.QueryRowContext(ctx, jobSelect+" WHERE id=?", id))
		return err
	})
	return j, err
}

func (s *Store) acquire(ctx context.Context, id string) (lease, Job, error) {
	if !validID(id) {
		return lease{}, Job{}, fmt.Errorf("invalid job ID")
	}
	owner, err := randomID()
	if err != nil {
		return lease{}, Job{}, err
	}
	var l lease
	var j Job
	err = s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		var err error
		j, err = scanJob(tx.QueryRowContext(ctx, jobSelect+" WHERE id=?", id))
		if errors.Is(err, sql.ErrNoRows) {
			var active int
			if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM m01_rank_job WHERE state IN ('pending','running','paused')").Scan(&active); err != nil {
				return err
			}
			if active != 0 {
				return fmt.Errorf("%w: another ranking job must finish or be canceled", ErrConflict)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_rank_job(id,state,created_ms,budget) VALUES(?,'pending',?,?)", id, now, jobBudget); err != nil {
				return err
			}
			j, err = scanJob(tx.QueryRowContext(ctx, jobSelect+" WHERE id=?", id))
		}
		if err != nil {
			return err
		}
		if j.State == "complete" || j.State == "failed" {
			return nil
		}
		if j.State != "pending" || j.StopRequested {
			return fmt.Errorf("%w: job %s is %s", ErrConflict, id, j.State)
		}
		if j.Used > 0 && (now < j.CreatedMS || now-j.CreatedMS > s.policy.MaxBatchAge.Milliseconds()) {
			if err := stopFailed(ctx, tx, id, "batch_age_exceeded"); err != nil {
				return err
			}
			j.State, j.Reason = "failed", "batch_age_exceeded"
			return nil
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_rank_job SET state='running',owner=?,generation=generation+1,lease_until_ms=? WHERE id=?", owner, now+leaseTTL.Milliseconds(), id); err != nil {
			return err
		}
		j, err = scanJob(tx.QueryRowContext(ctx, jobSelect+" WHERE id=?", id))
		l = lease{job: id, owner: owner, generation: j.Generation}
		return err
	})
	return l, j, err
}

func checkLease(ctx context.Context, tx *sql.Tx, l lease, now int64) (Job, error) {
	j, err := scanJob(tx.QueryRowContext(ctx, jobSelect+" WHERE id=?", l.job))
	if err != nil {
		return j, err
	}
	if j.State != "running" || j.Owner == nil || *j.Owner != l.owner || j.Generation != l.generation || j.LeaseUntilMS == nil || now >= *j.LeaseUntilMS {
		return j, ErrLease
	}
	return j, nil
}

func (s *Store) renew(ctx context.Context, l lease) (Job, error) {
	var j Job
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		var err error
		j, err = checkLease(ctx, tx, l, now)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE m01_rank_job SET lease_until_ms=? WHERE id=?", now+leaseTTL.Milliseconds(), j.ID)
		return err
	})
	return j, err
}

func markGap(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, "UPDATE m01_source_status SET healthy=0 WHERE source=?", Binance)
	return err
}

func stopFailed(ctx context.Context, tx *sql.Tx, id, reason string) error {
	if _, err := tx.ExecContext(ctx, "UPDATE m01_rank_job SET state='failed',reason=?,owner=NULL,lease_until_ms=NULL WHERE id=?", reason, id); err != nil {
		return err
	}
	return markGap(ctx, tx)
}

// Pause requests a stop at the page boundary. It cannot refund reservations or
// erase a page already received. Resume is explicit and preserves the budget.
func (s *Store) Pause(ctx context.Context, id string) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		j, err := scanJob(tx.QueryRowContext(ctx, jobSelect+" WHERE id=?", id))
		if err != nil {
			return err
		}
		switch j.State {
		case "running":
			_, err = tx.ExecContext(ctx, "UPDATE m01_rank_job SET stop_requested=1 WHERE id=?", id)
		case "pending":
			_, err = tx.ExecContext(ctx, "UPDATE m01_rank_job SET state='paused',stop_requested=1 WHERE id=?", id)
		case "paused":
			return nil
		default:
			return ErrConflict
		}
		if err != nil {
			return err
		}
		if j.Used > 0 {
			return markGap(ctx, tx)
		}
		return nil
	})
}

func (s *Store) Resume(ctx context.Context, id string) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, "UPDATE m01_rank_job SET state='pending',stop_requested=0,reason='' WHERE id=? AND state='paused'", id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrConflict
		}
		return nil
	})
}

func (s *Store) Cancel(ctx context.Context, id string) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		j, err := scanJob(tx.QueryRowContext(ctx, jobSelect+" WHERE id=?", id))
		if err != nil {
			return err
		}
		if j.State != "pending" && j.State != "paused" {
			return fmt.Errorf("pause running job before cancel")
		}
		return stopFailed(ctx, tx, id, "canceled")
	})
}

func (s *Store) release(ctx context.Context, l lease, pause bool, reason string) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		j, err := checkLease(ctx, tx, l, s.clock.Now().UnixMilli())
		if err != nil {
			return err
		}
		var reserved int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM m01_request WHERE job_id=? AND outcome='reserved'", j.ID).Scan(&reserved); err != nil {
			return err
		}
		if reserved != 0 {
			return fmt.Errorf("%w: unresolved reservation", ErrBlocked)
		}
		state := "pending"
		if pause || j.StopRequested {
			state = "paused"
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_rank_job SET state=?,reason=?,owner=NULL,lease_until_ms=NULL WHERE id=?", state, reason, j.ID); err != nil {
			return err
		}
		if j.Used > 0 && state == "paused" {
			return markGap(ctx, tx)
		}
		return nil
	})
}

// Recover only expired leases. An uncertain HTTP attempt is never replayed or
// refunded; invalidate that batch, preserve charge and apply a full-hour guard.
func (s *Store) Recover(ctx context.Context) (int, error) {
	count := 0
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		rows, err := tx.QueryContext(ctx, jobSelect+" WHERE state='running' AND lease_until_ms<=? LIMIT 100", now)
		if err != nil {
			return err
		}
		var jobs []Job
		for rows.Next() {
			j, err := scanJob(rows)
			if err != nil {
				rows.Close()
				return err
			}
			jobs = append(jobs, j)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, j := range jobs {
			res, err := tx.ExecContext(ctx, "UPDATE m01_request SET outcome='unknown',finished_ms=?,reason='expired_inflight' WHERE job_id=? AND outcome='reserved'", now, j.ID)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n > 0 {
				if _, err := tx.ExecContext(ctx, "UPDATE m01_guard SET block_until_ms=max(block_until_ms,?),last_clock_ms=max(last_clock_ms,?) WHERE source=?", now+hourMS, now, Binance); err != nil {
					return err
				}
				if err := stopFailed(ctx, tx, j.ID, "expired_inflight"); err != nil {
					return err
				}
			} else if j.Used > 0 && now-j.CreatedMS > s.policy.MaxBatchAge.Milliseconds() {
				if err := stopFailed(ctx, tx, j.ID, "batch_age_exceeded"); err != nil {
					return err
				}
			} else {
				state := "pending"
				if j.StopRequested {
					state = "paused"
				}
				if _, err := tx.ExecContext(ctx, "UPDATE m01_rank_job SET state=?,owner=NULL,lease_until_ms=NULL WHERE id=?", state, j.ID); err != nil {
					return err
				}
				if j.Used > 0 {
					if err := markGap(ctx, tx); err != nil {
						return err
					}
				}
			}
			count++
		}
		return nil
	})
	return count, err
}
