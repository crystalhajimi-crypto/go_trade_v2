package collector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Schedule is durable. No network is started by configuration or status.
// An external service can call the explicit live tick periodically; each tick
// uses the same ranking lease and request gate as a manual batch.
type Schedule struct {
	IntervalMS int64
	NextDueMS  int64
	ActiveJob  *string
}

type ScheduleTick struct {
	Schedule Schedule
	Job      *Job
	Reason   string
}

func readSchedule(ctx context.Context, q queryer) (Schedule, error) {
	var v Schedule
	err := q.QueryRowContext(ctx, "SELECT interval_ms,next_due_ms,active_job FROM m01_rank_schedule WHERE id=1").Scan(&v.IntervalMS, &v.NextDueMS, &v.ActiveJob)
	if err == nil && (v.IntervalMS < hourMS || v.IntervalMS > int64(7*24*time.Hour/time.Millisecond) || v.NextDueMS <= 0) {
		return v, ErrConflict
	}
	return v, err
}

// ConfigureSchedule explicitly chooses a cadence. Updating a cadence preserves
// the current due time and never duplicates or interrupts a job.
func (s *Store) ConfigureSchedule(ctx context.Context, interval time.Duration) (Schedule, error) {
	if interval < time.Hour || interval > 7*24*time.Hour || interval%time.Millisecond != 0 {
		return Schedule{}, fmt.Errorf("ranking schedule interval must be 1h..168h")
	}
	var v Schedule
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO m01_rank_schedule VALUES(1,?,?,NULL)
ON CONFLICT(id) DO UPDATE SET interval_ms=excluded.interval_ms`, interval.Milliseconds(), s.clock.Now().UnixMilli())
		if err != nil {
			return err
		}
		v, err = readSchedule(ctx, tx)
		return err
	})
	return v, err
}

func (s *Store) claimScheduled(ctx context.Context) (ScheduleTick, error) {
	var out ScheduleTick
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		v, err := readSchedule(ctx, tx)
		if err != nil {
			return err
		}
		if v.ActiveJob != nil {
			j, err := scanJob(tx.QueryRowContext(ctx, jobSelect+" WHERE id=?", *v.ActiveJob))
			if err != nil {
				return err
			}
			out.Job = &j
			switch j.State {
			case "complete", "failed":
				// No catch-up burst after downtime. Next due is measured from
				// terminal observation, not the number of missed periods.
				if _, err := tx.ExecContext(ctx, "UPDATE m01_rank_schedule SET active_job=NULL,next_due_ms=? WHERE id=1", now+v.IntervalMS); err != nil {
					return err
				}
				v.ActiveJob = nil
				v.NextDueMS = now + v.IntervalMS
				out.Reason = "previous_terminal"
			default:
				out.Reason = j.State
			}
			out.Schedule = v
			return nil
		}
		out.Schedule = v
		if now < v.NextDueMS {
			out.Reason = "not_due"
			return nil
		}
		// Do not launch a scheduled batch while a manual job is in flight,
		// paused, or waiting for budget.
		var active int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM m01_rank_job WHERE state IN ('pending','running','paused')").Scan(&active); err != nil {
			return err
		}
		if active != 0 {
			out.Reason = "other_job_active"
			return nil
		}
		id, err := randomID()
		if err != nil {
			return err
		}
		id = "rank-scheduled-" + id
		if _, err := tx.ExecContext(ctx, "INSERT INTO m01_rank_job(id,state,created_ms,budget) VALUES(?,'pending',?,?)", id, now, jobBudget); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_rank_schedule SET active_job=? WHERE id=1", id); err != nil {
			return err
		}
		j, err := scanJob(tx.QueryRowContext(ctx, jobSelect+" WHERE id=?", id))
		out.Schedule.ActiveJob = &id
		out.Job = &j
		out.Reason = "pending"
		return err
	})
	return out, err
}

// ScheduledOnce is explicitly live. It recovers expired leases, never resumes
// an operator-paused job, and creates at most one batch per due period.
func (s *Store) ScheduledOnce(ctx context.Context, progress Progress) (ScheduleTick, error) {
	return s.scheduledOnce(ctx, func(id string) (Job, error) { return s.RunRanking(ctx, id, progress) })
}
func (s *Store) scheduledOnce(ctx context.Context, run func(string) (Job, error)) (ScheduleTick, error) {
	if _, err := s.Recover(ctx); err != nil {
		return ScheduleTick{}, err
	}
	out, err := s.claimScheduled(ctx)
	if err != nil || out.Reason != "pending" || out.Job == nil {
		return out, err
	}
	job, runErr := run(out.Job.ID)
	if job.ID != "" {
		out.Job = &job
		out.Reason = job.State
	}
	if job.State == "complete" || job.State == "failed" {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		next, err := s.claimScheduled(cleanup)
		if err == nil {
			out.Schedule = next.Schedule
		}
		return out, errors.Join(runErr, err)
	}
	return out, runErr
}
