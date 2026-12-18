package collector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"
)

type PlanResult struct {
	Source                                      string
	Eligible                                    int
	Created                                     []DeepJob
	SkippedActive, SkippedNotDue, SkippedDenied int
	RepairCreated                               int
	ActiveBefore                                int
	QueueFull                                   bool
}

type workCandidate struct {
	id, endpoint, activity string
	due                    int64
	priority               int
}

func cadence(source, endpoint, activity string) time.Duration {
	if source == Radar {
		switch endpoint {
		case "traders", "events":
			return 10 * time.Minute
		case "history":
			return 4 * time.Hour
		default:
			return time.Hour
		}
	}
	var d time.Duration
	switch endpoint {
	case "orders":
		d = time.Hour
	case "positions", "detail":
		d = 6 * time.Hour
	default:
		d = 24 * time.Hour
	}
	if activity != "core" {
		d *= 4
	}
	return d
}

// PlanDeep is explicit and network-free. It creates a bounded number of
// durable jobs from current authorization and endpoint-specific cadence,
// not from old favorites or unverified identities. No backlog catch-up burst.
func (s *Store) PlanDeep(ctx context.Context, source string, limit, budget int) (PlanResult, error) {
	return s.planDeep(ctx, source, limit, budget, false)
}

func (s *Store) planDeep(ctx context.Context, source string, limit, budget int, automatic bool) (PlanResult, error) {
	out := PlanResult{Source: source}
	if (source != Binance && source != Radar) || limit < 1 || limit > 100 || budget < 1 || budget > 100 {
		return out, fmt.Errorf("plan limit/budget must be 1..100")
	}
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		var candidates []workCandidate
		if source == Radar {
			for _, ep := range []string{"traders", "events", "history"} {
				candidates = append(candidates, workCandidate{endpoint: ep, activity: "core", priority: 1})
			}
		}
		rows, err := tx.QueryContext(ctx, "SELECT source_id,activity FROM m01_member WHERE source=? AND qualification='historical_verified' AND (activity IN ('core','observe100','observe1000') OR source=?) ORDER BY source_id LIMIT 100001", source, Radar)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id, activity string
			if err := rows.Scan(&id, &activity); err != nil {
				rows.Close()
				return err
			}
			if len(candidates) > 400000 {
				rows.Close()
				return fmt.Errorf("plan member bound exceeded")
			}
			endpoints := []string{"detail", "orders", "positions", "copiers"}
			if source == Radar {
				endpoints = []string{"trader_detail"}
			}
			for _, ep := range endpoints {
				candidates = append(candidates, workCandidate{id: id, endpoint: ep, activity: activity})
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		// A single aggregate query avoids N+1 scans of historical jobs.
		type pair struct{ id, endpoint string }
		type recent struct {
			at     int64
			active bool
		}
		history := map[pair]recent{}
		rows, err = tx.QueryContext(ctx, `SELECT source_id,endpoint,max(coalesce(finished_ms,created_ms)),max(state IN ('pending','running','paused'))
 FROM m01_deep_job WHERE source=? GROUP BY source_id,endpoint LIMIT 400001`, source)
		if err != nil {
			return err
		}
		for rows.Next() {
			var k pair
			var v recent
			if err := rows.Scan(&k.id, &k.endpoint, &v.at, &v.active); err != nil {
				rows.Close()
				return err
			}
			history[k] = v
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(history) > 400000 {
			return fmt.Errorf("plan history bound exceeded")
		}
		// A positively observed return can make one refresh due immediately;
		// do not reset the old observation timer or fabricate a historical watermark.
		returns := map[string]int64{}
		if source == Binance {
			rows, err := tx.QueryContext(ctx, `SELECT e.source_id,max(e.at_ms) FROM m01_lifecycle_event e JOIN m01_member m ON m.source=e.source AND m.source_id=e.source_id
   WHERE e.source=? AND e.kind IN ('return_top1000','enter_top100') AND m.backfill_pending=1 GROUP BY e.source_id LIMIT 100001`, source)
			if err != nil {
				return err
			}
			for rows.Next() {
				var id string
				var at int64
				if err := rows.Scan(&id, &at); err != nil {
					rows.Close()
					return err
				}
				returns[id] = at
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return err
			}
		}
		type candidate struct{ job, id string }
		var gaps []candidate
		repairIDs := map[string]bool{}
		if source == Binance {

			rows, err := tx.QueryContext(ctx, `SELECT g.job_id,j.source_id FROM m01_deep_gap g JOIN m01_deep_job j ON j.id=g.job_id
   WHERE j.source=? AND j.endpoint='orders' AND g.resolved_by IS NULL AND g.reason<>'canceled' AND g.recorded_ms<=?
   AND NOT EXISTS(SELECT 1 FROM m01_deep_job a WHERE a.source=j.source AND a.source_id=j.source_id AND a.endpoint=j.endpoint
    AND (a.state IN ('pending','running','paused') OR (a.mode='backfill' AND coalesce(a.finished_ms,a.created_ms)>?)))
   ORDER BY g.recorded_ms,g.job_id LIMIT 32`, source, now-hourMS, now-hourMS)
			if err != nil {
				return err
			}

			for rows.Next() {
				var g candidate
				if err := rows.Scan(&g.job, &g.id); err != nil {
					rows.Close()
					return err
				}
				gaps = append(gaps, g)
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return err
			}
			for _, g := range gaps {
				repairIDs[g.id] = true
			}
		}
		due := make([]workCandidate, 0, len(candidates))
		for _, c := range candidates {
			a, err := authorization(ctx, tx, source, c.id, c.endpoint, now, s.policy)
			if err != nil {
				return err
			}
			if !a.Allowed {
				out.SkippedDenied++
				continue
			}
			out.Eligible++
			if c.endpoint == "orders" && repairIDs[c.id] {
				continue
			}
			c.activity = a.Activity
			c.priority = deepPriority(source, c.id, c.endpoint, "refresh", a.Activity)
			old, ok := history[pair{c.id, c.endpoint}]
			if old.active {
				out.SkippedActive++
				continue
			}
			if ok {
				c.due = old.at + cadence(source, c.endpoint, c.activity).Milliseconds()
				if returns[c.id] > old.at {
					c.due = returns[c.id]
				}
				if c.due > now {
					out.SkippedNotDue++
					continue
				}
			}
			due = append(due, c)
		}
		sort.Slice(due, func(i, j int) bool {
			a, b := due[i], due[j]
			if a.priority != b.priority {
				return a.priority < b.priority
			}
			if source == Radar && (a.endpoint == "traders") != (b.endpoint == "traders") {
				return a.endpoint == "traders"
			}
			if a.due != b.due {
				return a.due < b.due
			}
			if a.id != b.id {
				return a.id < b.id
			}
			return a.endpoint < b.endpoint
		})
		// Bound persistent active backlog as well as each plan call.
		var active int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM m01_deep_job WHERE source=? AND state IN ('pending','running','paused')", source).Scan(&active); err != nil {
			return err
		}
		out.ActiveBefore = active
		capacity := 1000
		if automatic {
			capacity = limit
		}
		limit = min(limit, max(0, capacity-active))
		out.QueueFull = limit == 0
		// A stale radar list can suspend all queued detail jobs. Reserve one
		// discovery slot so the full automatic queue cannot deadlock itself.
		if automatic && source == Radar && limit == 0 && active < 1000 && len(due) > 0 && due[0].endpoint == "traders" {
			limit = 1
		}
		for _, c := range due[:min(limit, len(due))] {
			id, err := randomID()
			if err != nil {
				return err
			}
			spec := DeepSpec{ID: "deep-" + id, Source: source, SourceID: c.id, Endpoint: c.endpoint, Budget: budget}
			if c.endpoint == "detail" || source == Radar {
				spec.Budget = 1
			}
			j, err := s.enqueueDeep(ctx, tx, spec, now)
			if err != nil {
				return err
			}
			out.Created = append(out.Created, j)
		}
		if source == Binance && len(out.Created) < limit {
			for _, g := range gaps {
				a, err := authorization(ctx, tx, source, g.id, "orders", now, s.policy)
				if err != nil {
					return err
				}
				if !a.Allowed {
					continue
				}
				j, err := s.planRepair(ctx, tx, g.job, budget, now)
				if err != nil {
					return err
				}
				if j.ID != "" {
					out.Created = append(out.Created, j)
					out.RepairCreated++
					break
				}
			}
		}
		return nil
	})
	return out, err
}

// RepairOrderGap plans one uncovered interval of a failed/partial window.
// Completed child windows are reconciled by interval union. Split requests
// use the *same* authorization and budgets as ordinary collection.
func (s *Store) RepairOrderGap(ctx context.Context, jobID string, budget int) (DeepJob, error) {
	var out DeepJob
	if budget < 1 || budget > 100 {
		return out, fmt.Errorf("repair budget must be 1..100")
	}
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		var err error
		out, err = s.planRepair(ctx, tx, jobID, budget, s.clock.Now().UnixMilli())
		return err
	})
	return out, err
}

func (s *Store) planRepair(ctx context.Context, tx *sql.Tx, jobID string, budget int, now int64) (DeepJob, error) {
	var out DeepJob
	err := func() error {
		job, err := scanDeep(tx.QueryRowContext(ctx, deepSelect+" WHERE id=?", jobID))
		if err != nil {
			return err
		}
		if job.Source != Binance || job.Endpoint != "orders" || job.WindowStartMS == nil || job.WindowEndMS == nil || (job.State != "partial" && job.State != "failed") {
			return fmt.Errorf("only failed/partial order windows are repairable")
		}

		var resolved *string
		if err := tx.QueryRowContext(ctx, "SELECT resolved_by FROM m01_deep_gap WHERE job_id=?", jobID).Scan(&resolved); err != nil {
			return err
		}
		if resolved != nil {
			return fmt.Errorf("gap already resolved by %s", *resolved)
		}
		start, end, last, err := uncoveredOrderWindow(ctx, tx, job)
		if err != nil {
			return err
		}
		if start >= end {
			_, err = tx.ExecContext(ctx, "UPDATE m01_deep_gap SET resolved_by=? WHERE job_id=?", last, jobID)
			return err
		}
		// Small windows reduce time-boundary/page-budget risk. Do not split to
		// invalid zero-length intervals; one millisecond limits remain explicit.
		span := end - start
		if span > time.Minute.Milliseconds() {
			end = start + min(span/2, 24*time.Hour.Milliseconds())
		}
		id, err := randomID()
		if err != nil {
			return err
		}
		out, err = s.enqueueDeep(ctx, tx, DeepSpec{ID: "repair-" + id, Source: job.Source, SourceID: job.SourceID, Endpoint: job.Endpoint, Mode: "backfill", StartMS: &start, EndMS: &end, Budget: budget}, now)
		return err
	}()
	return out, err
}

// Returns first uncovered interval and last job whose interval contributed.
// Only complete successful order jobs are used, never raw row count alone.
func uncoveredOrderWindow(ctx context.Context, q queryer, j DeepJob) (int64, int64, string, error) {
	start, end := *j.WindowStartMS, *j.WindowEndMS
	last := ""
	rows, err := q.QueryContext(ctx, `SELECT id,window_start_ms,window_end_ms FROM m01_deep_job
 WHERE source=? AND source_id=? AND endpoint='orders' AND state='complete' AND finished_ms>=? AND window_end_ms>=? AND window_start_ms<=?
 ORDER BY window_start_ms,window_end_ms DESC LIMIT 10001`, j.Source, j.SourceID, j.FinishedMS, start, end)
	if err != nil {
		return 0, 0, "", err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id string
		var lo, hi int64
		if err := rows.Scan(&id, &lo, &hi); err != nil {
			return 0, 0, "", err
		}
		n++
		if n > 10000 {
			return 0, 0, "", fmt.Errorf("repair interval limit")
		}
		if hi <= start {
			continue
		}
		if lo > start {
			return start, min(end, lo), last, nil
		}
		start = hi
		last = id
		if start >= end {
			return end, end, last, nil
		}
	}
	if err := rows.Err(); err != nil {
		return 0, 0, "", err
	}
	return start, end, last, nil
}

// Reconcile original gaps after a complete repair. Partial/failed child
// attempts stay auditable. The actual union, not merely a child's count,
// determines whether its parent gap is closed.
func (s *Store) ReconcileGaps(ctx context.Context, source, id string) (int, error) {
	count := 0
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT j.id,j.window_start_ms,j.window_end_ms,j.finished_ms FROM m01_deep_job j JOIN m01_deep_gap g ON g.job_id=j.id
 WHERE j.source=? AND j.source_id=? AND j.endpoint='orders' AND g.resolved_by IS NULL LIMIT 1000`, source, id)
		if err != nil {
			return err
		}
		var gaps []DeepJob
		for rows.Next() {
			j := DeepJob{Source: source, SourceID: id}
			if err := rows.Scan(&j.ID, &j.WindowStartMS, &j.WindowEndMS, &j.FinishedMS); err != nil {
				rows.Close()
				return err
			}
			gaps = append(gaps, j)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, g := range gaps {
			if g.WindowStartMS == nil || g.WindowEndMS == nil {
				continue
			}
			lo, hi, last, err := uncoveredOrderWindow(ctx, tx, g)
			if err != nil {
				return err
			}
			if lo >= hi && last != "" {
				if _, err := tx.ExecContext(ctx, "UPDATE m01_deep_gap SET resolved_by=? WHERE job_id=?", last, g.ID); err != nil {
					return err
				}
				count++
			}
		}
		return nil
	})
	return count, err
}

type DispatchResult struct {
	Ranking *Job
	Deep    *DeepTick
	Plan    *PlanResult
	Reason  string
}

// Dispatch is a single explicit scheduler tick, with P0 before deep work.
// 911Quant can independently tick in another process; no hidden goroutine.
func (s *Store) Dispatch(ctx context.Context, source string, limit, budget int, progress Progress) (DispatchResult, error) {
	var out DispatchResult
	if (source != Binance && source != Radar) || limit < 1 || limit > 100 || budget < 1 || budget > 100 {
		return out, fmt.Errorf("unknown source or invalid plan limits")
	}
	if source == Binance {
		if _, err := s.Recover(ctx); err != nil {
			return out, err
		}
		var manual *Job
		var configured bool
		if err := s.db.Query(ctx, func(c *sql.Conn) error {
			j, err := scanJob(c.QueryRowContext(ctx, jobSelect+" WHERE state IN ('pending','running','paused') ORDER BY created_ms,id LIMIT 1"))
			if err == nil {
				manual = &j
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			return c.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM m01_rank_schedule)").Scan(&configured)
		}); err != nil {
			return out, err
		}
		if manual != nil {
			out.Ranking = manual
			out.Reason = "ranking_priority"
			if manual.State != "pending" {
				return out, nil
			}
			j, err := s.RunRanking(ctx, manual.ID, progress)
			out.Ranking = &j
			return out, err
		}
		if configured {
			tick, err := s.ScheduledOnce(ctx, progress)
			if err != nil || tick.Reason == "complete" || tick.Reason == "failed" || tick.Reason == "pending" || tick.Reason == "other_job_active" || tick.Reason == "running" || tick.Reason == "paused" {
				out.Ranking = tick.Job
				out.Reason = tick.Reason
				return out, err
			}
		}
	}
	plan, err := s.planDeep(ctx, source, limit, budget, true)
	out.Plan = &plan
	if err != nil {
		return out, err
	}
	tick, err := s.DeepOnce(ctx, source)
	out.Deep = &tick
	out.Reason = tick.Reason
	return out, err
}

type WorkerResult struct {
	Source                         string
	Ticks                          int
	LastReason                     string
	StartedMS, FinishedMS          int64
	RecoverableFailures            int
	PeakHeapBytes, PeakGoSysBytes  uint64
	PeakDBBytes, PeakWALBytes      int64
	PeakActiveQueue                int
	RequestsAtStart, RequestsAtEnd int
	Samples                        int
}

// Only durable transient failures may wait out an existing finite cooldown.
// Unknown requests, access restrictions and storage/ownership failures stop.
func (s *Store) workerCooldown(ctx context.Context, source string, result DispatchResult, dispatchErr error) (int64, error) {
	var id string
	rank := result.Ranking != nil && result.Ranking.State == "failed"
	if rank {
		id = result.Ranking.ID
	} else if result.Deep != nil && result.Deep.Job != nil && result.Deep.Job.State == "failed" {
		// A failed job snapshot is not enough: only the typed error emitted
		// after successful durable settlement may be isolated here.
		failure, ok := dispatchErr.(*deepJobFailure)
		if !ok || failure.jobID != result.Deep.Job.ID || failure.reason != result.Deep.Job.Reason ||
			result.Deep.Job.Source != source || result.Deep.Reason != failure.reason {
			return 0, nil
		}
		id = result.Deep.Job.ID
	}
	if id == "" {
		return 0, nil
	}
	var until int64
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		g, err := readSourceGuard(ctx, c, source)
		if err != nil {
			return err
		}
		if g.blocked || g.blockUntil <= s.clock.Now().UnixMilli() || s.verifyHandoff(g) != nil {
			return nil
		}
		var transient bool
		q := "SELECT EXISTS(SELECT 1 FROM m01_request r WHERE r.source=? AND r.job_id=? AND r.id=? AND r.outcome='failed' AND (r.reason IN ('cross_page_order_drift','cross_page_identity_duplicate','reported_total_changed') OR r.http_status=429 OR r.http_status BETWEEN 500 AND 599 OR (r.http_status=0 AND r.reason='transport_error')))"
		if !rank {
			q = "SELECT EXISTS(SELECT 1 FROM m01_request r JOIN m01_deep_attempt a ON a.request_id=r.id WHERE r.source=? AND a.job_id=? AND r.id=? AND r.outcome='failed' AND (r.http_status=429 OR r.http_status BETWEEN 500 AND 599 OR (r.http_status=0 AND r.reason='transport_error') OR (r.source='binance_copy' AND r.http_status=200 AND r.reason='cross_page_duplicate' AND EXISTS(SELECT 1 FROM m01_payload p WHERE p.hash=r.response_hash) AND EXISTS(SELECT 1 FROM m01_deep_gap g WHERE g.job_id=a.job_id AND g.reason=r.reason))))"
		}
		if err := c.QueryRowContext(ctx, q, source, id, g.seal).Scan(&transient); err != nil {
			return err
		}
		if transient {
			until = g.blockUntil
		}
		return nil
	})
	return until, err
}

func (s *Store) workerSample(ctx context.Context, out *WorkerResult) error {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	out.PeakHeapBytes = max(out.PeakHeapBytes, m.HeapAlloc)
	out.PeakGoSysBytes = max(out.PeakGoSysBytes, m.Sys)
	if f, err := os.Stat(s.path); err == nil {
		out.PeakDBBytes = max(out.PeakDBBytes, f.Size())
	} else {
		return err
	}
	if f, err := os.Stat(s.path + "-wal"); err == nil {
		out.PeakWALBytes = max(out.PeakWALBytes, f.Size())
	} else if !os.IsNotExist(err) {
		return err
	}
	var n, active int
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_request WHERE source=?", out.Source).Scan(&n); err != nil {
			return err
		}
		return c.QueryRowContext(ctx, "SELECT count(*) FROM m01_deep_job WHERE source=? AND state IN ('pending','running','paused')", out.Source).Scan(&active)
	})
	if err != nil {
		return err
	}
	if out.Samples == 0 {
		out.RequestsAtStart = n
	}
	out.RequestsAtEnd = n
	out.PeakActiveQueue = max(out.PeakActiveQueue, active)
	out.Samples++
	return nil
}

// RunWorker is opt-in, bounded and cancelable. Each source may use its own
// process on the same runtime; SQLite and the source guard enforce shared
// reservations. Never restart a failed batch automatically in a tight loop.
func (s *Store) RunWorker(ctx context.Context, source string, limit, budget int, duration time.Duration, progress Progress, report func(DispatchResult)) (WorkerResult, error) {
	out := WorkerResult{Source: source, StartedMS: s.clock.Now().UnixMilli()}
	if duration < time.Minute || duration > 72*time.Hour || (source != Binance && source != Radar) || limit < 1 || limit > 100 || budget < 1 || budget > 100 {
		return out, fmt.Errorf("worker duration 1m..72h, source and plan limits required")
	}
	run, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	if err := s.workerSample(run, &out); err != nil {
		return out, err
	}
	for run.Err() == nil {
		result, err := s.Dispatch(ctx, source, limit, budget, progress)
		out.Ticks++
		out.LastReason = result.Reason
		if result.Plan != nil {
			out.PeakActiveQueue = max(out.PeakActiveQueue, result.Plan.ActiveBefore+len(result.Plan.Created))
		}
		if report != nil {
			report(result)
		}
		wait := 8 * time.Second
		if err != nil {
			if ctx.Err() != nil {
				out.FinishedMS = s.clock.Now().UnixMilli()
				out.LastReason = "worker_context_ended_during_dispatch"
				return out, err
			}
			var deferred *WaitError
			if !errors.As(err, &deferred) {
				until, checkErr := s.workerCooldown(ctx, source, result, err)
				if checkErr != nil || until == 0 {
					out.FinishedMS = s.clock.Now().UnixMilli()
					return out, errors.Join(err, checkErr)
				}
				out.RecoverableFailures++
				out.LastReason = "persisted_transient_cooldown"
				wait = max(wait, time.Duration(until-s.clock.Now().UnixMilli())*time.Millisecond)
			} else {
				wait = max(wait, time.Duration(deferred.UntilMS-s.clock.Now().UnixMilli())*time.Millisecond)
			}
		}
		if result.Deep != nil && result.Deep.Job != nil && result.Deep.Job.State == "pending" {
			wait = max(wait, time.Duration(result.Deep.Job.DueMS-s.clock.Now().UnixMilli())*time.Millisecond)
		}
		if ctx.Err() == nil {
			if err := s.workerSample(ctx, &out); err != nil {
				out.FinishedMS = s.clock.Now().UnixMilli()
				return out, err
			}
		}
		// Wake periodically to observe new priority work; no busy polling.
		timer := time.NewTimer(min(wait, time.Minute))
		select {
		case <-run.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	out.FinishedMS = s.clock.Now().UnixMilli()
	if ctx.Err() != nil {
		out.LastReason = "worker_canceled"
		return out, ctx.Err()
	}
	out.LastReason = "worker_duration_elapsed"
	return out, nil
}
