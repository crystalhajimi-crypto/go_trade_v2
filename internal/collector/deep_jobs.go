package collector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const (
	maxOrderWindow     = 7 * 24 * time.Hour
	defaultOrderWindow = 24 * time.Hour
	overlapWindow      = time.Hour
)

// DeepJob is the durable page-level work unit. Used includes every debit,
// even an unknown/failed request. Complete only describes the requested
// response/window; it never declares complete account history.
type DeepJob struct {
	ID, Source, SourceID, Endpoint, Mode, State string
	CreatedMS, DueMS                            int64
	Priority                                    int
	WindowStartMS, WindowEndMS                  *int64
	Page                                        int
	Cursor                                      string
	FirstTotal                                  *int
	RowCount, Used, Budget                      int
	Owner                                       *string
	Generation                                  int64
	LeaseUntilMS                                *int64
	StopRequested                               bool
	Reason                                      string
	FinishedMS                                  *int64
}

const deepSelect = `SELECT id,source,source_id,endpoint,mode,state,created_ms,due_ms,priority,
window_start_ms,window_end_ms,page,cursor,first_total,row_count,used,budget,owner,generation,
lease_until_ms,stop_requested,reason,finished_ms FROM m01_deep_job`

func scanDeep(r scanner) (DeepJob, error) {
	var j DeepJob
	err := r.Scan(&j.ID, &j.Source, &j.SourceID, &j.Endpoint, &j.Mode, &j.State, &j.CreatedMS, &j.DueMS, &j.Priority,
		&j.WindowStartMS, &j.WindowEndMS, &j.Page, &j.Cursor, &j.FirstTotal, &j.RowCount, &j.Used, &j.Budget, &j.Owner, &j.Generation, &j.LeaseUntilMS, &j.StopRequested, &j.Reason, &j.FinishedMS)
	return j, err
}
func (s *Store) DeepJob(ctx context.Context, id string) (DeepJob, error) {
	var j DeepJob
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		var err error
		j, err = scanDeep(c.QueryRowContext(ctx, deepSelect+" WHERE id=?", id))
		return err
	})
	return j, err
}

// Enqueue never sends. Only the source adapter's capability map and the
// common policy can create work. Per-page checks are independently mandatory.
type DeepSpec struct {
	ID, Source, SourceID, Endpoint, Mode string
	StartMS, EndMS                       *int64
	Budget                               int
}

func deepPriority(source, id, endpoint, mode, activity string) int {
	if mode == "backfill" || (source == Radar && endpoint == "history") {
		return 3
	}
	if id != "" && activity != "core" {
		return 2
	}
	return 1
}

func (s *Store) EnqueueDeep(ctx context.Context, spec DeepSpec) (DeepJob, error) {
	var out DeepJob
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		var err error
		out, err = s.enqueueDeep(ctx, tx, spec, s.clock.Now().UnixMilli())
		return err
	})
	return out, err
}
func (s *Store) enqueueDeep(ctx context.Context, tx *sql.Tx, spec DeepSpec, now int64) (DeepJob, error) {
	var out DeepJob
	endpoint, err := canonicalEndpoint(spec.Source, spec.SourceID, spec.Endpoint)
	if err != nil {
		return out, err
	}
	spec.Endpoint = endpoint
	if !validID(spec.ID) || spec.Budget < 1 || spec.Budget > 100 {
		return out, fmt.Errorf("invalid job ID or page budget (1..100)")
	}
	if endpoint == "orders" && spec.StartMS != nil {
		spec.Mode = "backfill"
	}
	if spec.Mode == "" {
		spec.Mode = "refresh"
		if endpoint == "orders" {
			spec.Mode = "incremental"
		}
	}
	if spec.Mode != "refresh" && spec.Mode != "incremental" && spec.Mode != "backfill" {
		return out, fmt.Errorf("invalid collection mode")
	}
	if endpoint != "orders" && (spec.StartMS != nil || spec.EndMS != nil || spec.Mode == "backfill") {
		return out, fmt.Errorf("explicit time windows supported only for orders")
	}
	if endpoint == "orders" && ((spec.StartMS == nil) != (spec.EndMS == nil) || (spec.Mode == "backfill" && spec.StartMS == nil)) {
		return out, fmt.Errorf("backfill requires an explicit bounded UTC window")
	}
	// Idempotency resolves generated incremental windows to the original job.
	existing, err := scanDeep(tx.QueryRowContext(ctx, deepSelect+" WHERE id=?", spec.ID))
	if err == nil {
		if existing.Source != spec.Source || existing.SourceID != spec.SourceID || existing.Endpoint != endpoint || existing.Mode != spec.Mode || existing.Budget != spec.Budget ||
			(spec.StartMS != nil && (existing.WindowStartMS == nil || *spec.StartMS != *existing.WindowStartMS || *spec.EndMS != *existing.WindowEndMS)) {
			return out, ErrConflict
		}
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	auth, err := authorization(ctx, tx, spec.Source, spec.SourceID, endpoint, now, s.policy)
	if err != nil {
		return out, err
	}
	if !auth.Allowed {
		return out, fmt.Errorf("%w: %s", ErrBlocked, auth.Reason)
	}
	priority := deepPriority(spec.Source, spec.SourceID, endpoint, spec.Mode, auth.Activity)
	if endpoint == "orders" {
		if spec.StartMS == nil {
			end := now
			start := now - defaultOrderWindow.Milliseconds()
			var through *int64
			err := tx.QueryRowContext(ctx, "SELECT covered_through_ms FROM m01_deep_watermark WHERE source=? AND source_id=? AND endpoint=?", spec.Source, spec.SourceID, endpoint).Scan(&through)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return out, err
			}
			if through != nil {
				if *through > now {
					return out, ErrConflict
				}
				start = max(int64(1), *through-overlapWindow.Milliseconds())
				end = min(now, start+maxOrderWindow.Milliseconds())
			}
			spec.StartMS, spec.EndMS = &start, &end
		}
		if *spec.StartMS <= 0 || *spec.EndMS > now || *spec.EndMS <= *spec.StartMS || *spec.EndMS-*spec.StartMS > maxOrderWindow.Milliseconds() {
			return out, fmt.Errorf("order window must be positive, at most 7 days, and not future")
		}
	}
	var active int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM m01_deep_job WHERE source=? AND state IN ('pending','running','paused')", spec.Source).Scan(&active); err != nil {
		return out, err
	}
	if active >= 1000 {
		return out, fmt.Errorf("%w: active queue limit", ErrBlocked)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO m01_deep_job(id,source,source_id,endpoint,mode,state,created_ms,due_ms,priority,window_start_ms,window_end_ms,budget)
 VALUES(?,?,?,?,?,'pending',?,?,?,?,?,?)`, spec.ID, spec.Source, spec.SourceID, endpoint, spec.Mode, now, now, priority, spec.StartMS, spec.EndMS, spec.Budget); err != nil {
		return out, err
	}
	return scanDeep(tx.QueryRowContext(ctx, deepSelect+" WHERE id=?", spec.ID))
}

func checkDeepLease(ctx context.Context, tx *sql.Tx, l lease, now int64) (DeepJob, error) {
	j, err := scanDeep(tx.QueryRowContext(ctx, deepSelect+" WHERE id=?", l.job))
	if err != nil {
		return j, err
	}
	if j.State != "running" || j.Owner == nil || *j.Owner != l.owner || j.Generation != l.generation || j.LeaseUntilMS == nil || now >= *j.LeaseUntilMS {
		return j, ErrLease
	}
	return j, nil
}

func rankPriority(ctx context.Context, q queryer, now int64) (bool, error) {
	var active bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM m01_rank_job WHERE state IN ('pending','running','paused'))
 OR EXISTS(SELECT 1 FROM m01_rank_schedule WHERE next_due_ms<=? AND active_job IS NULL)`, now).Scan(&active)
	return active, err
}

// Claim only a due page, never a full sweep. Recompute authorization and
// priority before selecting; deferred/denied jobs consume zero requests.
func (s *Store) claimDeep(ctx context.Context, source string) (lease, DeepJob, error) {
	var l lease
	var out DeepJob
	owner, err := randomID()
	if err != nil {
		return l, out, err
	}
	err = s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		if source == Binance {
			p, err := rankPriority(ctx, tx, now)
			if err != nil {
				return err
			}
			if p {
				return nil
			}
		}
		var busy bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM m01_deep_job WHERE source=? AND state='running') OR EXISTS(SELECT 1 FROM m01_request WHERE source=? AND outcome='reserved')", source, source).Scan(&busy); err != nil {
			return err
		}
		if busy {
			return nil
		}
		rows, err := tx.QueryContext(ctx, deepSelect+" WHERE source=? AND state='pending' AND due_ms<=? ORDER BY priority,CASE WHEN endpoint='traders' AND source='911quant' THEN 0 ELSE 1 END,CASE WHEN used>0 THEN 0 ELSE 1 END,due_ms,created_ms,id LIMIT 256", source, now)
		if err != nil {
			return err
		}
		var candidates []DeepJob
		for rows.Next() {
			j, err := scanDeep(rows)
			if err != nil {
				rows.Close()
				return err
			}
			candidates = append(candidates, j)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		// Recompute dynamic priority even for a manually queued/recovered job.
		best := -1
		for i, j := range candidates {
			a, err := authorization(ctx, tx, j.Source, j.SourceID, j.Endpoint, now, s.policy)
			if err != nil {
				return err
			}
			if !a.Allowed {
				if _, err := tx.ExecContext(ctx, "UPDATE m01_deep_job SET due_ms=?,reason=? WHERE id=?", now+60000, "authorization:"+a.Reason, j.ID); err != nil {
					return err
				}
				continue
			}
			p := deepPriority(j.Source, j.SourceID, j.Endpoint, j.Mode, a.Activity)
			candidates[i].Priority = p
			if best < 0 || p < candidates[best].Priority || (p == candidates[best].Priority && source == Radar && j.Endpoint == "traders" && candidates[best].Endpoint != "traders") {
				best = i
			}
		}
		if best < 0 {
			return nil
		}
		j := candidates[best]
		// Page-number/cursor coverage is not valid indefinitely. Never continue an
		// old partial traversal after prolonged downtime: preserve pages + gap.
		if j.Used > 0 && (now < j.CreatedMS || now-j.CreatedMS > s.policy.MaxBatchAge.Milliseconds()) {
			return finishDeep(ctx, tx, j, "partial", "batch_age_exceeded", now)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_deep_job SET state='running',owner=?,generation=generation+1,lease_until_ms=?,priority=? WHERE id=?", owner, now+leaseTTL.Milliseconds(), j.Priority, j.ID); err != nil {
			return err
		}
		out, err = scanDeep(tx.QueryRowContext(ctx, deepSelect+" WHERE id=?", j.ID))
		if err != nil {
			return err
		}
		l = lease{job: j.ID, owner: owner, generation: out.Generation}
		return nil
	})
	return l, out, err
}

func finishDeep(ctx context.Context, tx *sql.Tx, j DeepJob, state, reason string, now int64) error {
	if _, err := tx.ExecContext(ctx, "UPDATE m01_deep_job SET state=?,reason=?,owner=NULL,lease_until_ms=NULL,finished_ms=? WHERE id=?", state, reason, now, j.ID); err != nil {
		return err
	}
	if state == "failed" || state == "partial" {
		_, err := tx.ExecContext(ctx, "INSERT INTO m01_deep_gap(job_id,reason,window_start_ms,window_end_ms,recorded_ms) VALUES(?,?,?,?,?) ON CONFLICT(job_id) DO NOTHING", j.ID, reason, j.WindowStartMS, j.WindowEndMS, now)
		return err
	}
	return nil
}

func (s *Store) DeepControl(ctx context.Context, id, action string) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		j, err := scanDeep(tx.QueryRowContext(ctx, deepSelect+" WHERE id=?", id))
		if err != nil {
			return err
		}
		switch action {
		case "pause":
			if j.State == "paused" {
				return nil
			}
			if j.State == "running" {
				_, err = tx.ExecContext(ctx, "UPDATE m01_deep_job SET stop_requested=1 WHERE id=?", id)
				return err
			}
			if j.State == "pending" {
				_, err = tx.ExecContext(ctx, "UPDATE m01_deep_job SET state='paused',stop_requested=1 WHERE id=?", id)
				return err
			}
		case "resume":
			if j.State == "paused" {
				_, err = tx.ExecContext(ctx, "UPDATE m01_deep_job SET state='pending',stop_requested=0,due_ms=?,reason='' WHERE id=?", s.clock.Now().UnixMilli(), id)
				return err
			}
		case "cancel":
			if j.State == "paused" || j.State == "pending" {
				return finishDeep(ctx, tx, j, "failed", "canceled", s.clock.Now().UnixMilli())
			}
		}
		return ErrConflict
	})
}
func (s *Store) releaseDeep(ctx context.Context, l lease, reason string, due int64) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		j, err := checkDeepLease(ctx, tx, l, s.clock.Now().UnixMilli())
		if err != nil {
			return err
		}
		var inflight bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM m01_deep_attempt a JOIN m01_request r ON r.id=a.request_id WHERE a.job_id=? AND r.outcome='reserved')", j.ID).Scan(&inflight); err != nil {
			return err
		}
		if inflight {
			return ErrBlocked
		}
		state := "pending"
		if j.StopRequested {
			state = "paused"
		}
		_, err = tx.ExecContext(ctx, "UPDATE m01_deep_job SET state=?,owner=NULL,lease_until_ms=NULL,due_ms=?,reason=? WHERE id=?", state, due, reason, j.ID)
		return err
	})
}

func (s *Store) RecoverDeep(ctx context.Context) (int, error) {
	count := 0
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		rows, err := tx.QueryContext(ctx, deepSelect+" WHERE state='running' AND lease_until_ms<=? LIMIT 100", now)
		if err != nil {
			return err
		}
		var jobs []DeepJob
		for rows.Next() {
			j, e := scanDeep(rows)
			if e != nil {
				rows.Close()
				return e
			}
			jobs = append(jobs, j)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, j := range jobs {
			res, err := tx.ExecContext(ctx, `UPDATE m01_request SET outcome='unknown',reason='expired_deep_inflight',finished_ms=? WHERE outcome='reserved' AND id IN (SELECT request_id FROM m01_deep_attempt WHERE job_id=?)`, now, j.ID)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n > 0 {
				if _, err := tx.ExecContext(ctx, "UPDATE m01_guard SET block_until_ms=max(block_until_ms,?),last_clock_ms=max(last_clock_ms,?) WHERE source=?", now+hourMS, now, j.Source); err != nil {
					return err
				}
				if j.Source == Radar && j.Endpoint == "traders" {
					if _, err := tx.ExecContext(ctx, "UPDATE m01_radar_status SET healthy=0 WHERE id=1"); err != nil {
						return err
					}
				}
				if err := finishDeep(ctx, tx, j, "failed", "expired_deep_inflight", now); err != nil {
					return err
				}
			} else if j.Used > 0 && now-j.CreatedMS > s.policy.MaxBatchAge.Milliseconds() {
				if err := finishDeep(ctx, tx, j, "partial", "batch_age_exceeded", now); err != nil {
					return err
				}
			} else {
				state := "pending"
				if j.StopRequested {
					state = "paused"
				}
				if _, err := tx.ExecContext(ctx, "UPDATE m01_deep_job SET state=?,owner=NULL,lease_until_ms=NULL WHERE id=?", state, j.ID); err != nil {
					return err
				}
			}
			count++
		}
		return nil
	})
	return count, err
}
