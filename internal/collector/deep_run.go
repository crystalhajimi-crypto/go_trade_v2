package collector

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type deepReservation struct {
	id      string
	job     DeepJob
	at      int64
	request deepHTTP
}

func (s *Store) reserveDeep(ctx context.Context, l lease) (deepReservation, error) {
	var r deepReservation
	var previous guard
	id, err := randomID()
	if err != nil {
		return r, err
	}
	err = s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		j, err := checkDeepLease(ctx, tx, l, now)
		if err != nil {
			return err
		}
		if j.StopRequested || j.Used >= j.Budget || j.Page != j.Used+1 {
			return ErrBlocked
		}
		if j.Used > 0 && (now < j.CreatedMS || now-j.CreatedMS > s.policy.MaxBatchAge.Milliseconds()) {
			return ErrBlocked
		}
		a, err := authorization(ctx, tx, j.Source, j.SourceID, j.Endpoint, now, s.policy)
		if err != nil {
			return err
		}
		if !a.Allowed {
			return fmt.Errorf("%w: %s", ErrBlocked, a.Reason)
		}
		if j.Source == Binance {
			p, err := rankPriority(ctx, tx, now)
			if err != nil {
				return err
			}
			if p {
				return fmt.Errorf("%w: ranking priority", ErrBlocked)
			}
		}
		g, err := s.admitSource(ctx, tx, j.Source, j.Endpoint, now)
		if err != nil {
			return err
		}
		request, err := deepRequest(j)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(request)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO m01_request(id,source,generation,endpoint,page,at_ms,request_json,outcome)
 VALUES(?,?,?,?,?,?,?,'reserved')`, id, j.Source, l.generation, j.Endpoint, j.Page, now, raw); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO m01_deep_attempt VALUES(?,?,?,?,?)", id, j.ID, l.generation, j.Page, j.Cursor); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_deep_job SET used=used+1,created_ms=CASE WHEN used=0 THEN ? ELSE created_ms END WHERE id=?", now, j.ID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_guard SET seal=?,last_clock_ms=? WHERE source=?", id, now, j.Source); err != nil {
			return err
		}
		previous = g
		r = deepReservation{id: id, job: j, at: now, request: request}
		return nil
	})
	if err != nil {
		return deepReservation{}, err
	}
	if err := s.publishSeal(previous, id); err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		settle := s.db.Write(cleanup, func(tx *sql.Tx) error {
			now := s.clock.Now().UnixMilli()
			if _, e := tx.ExecContext(cleanup, "UPDATE m01_request SET outcome='unknown',finished_ms=?,reason='seal_publication_failed' WHERE id=? AND outcome='reserved'", now, id); e != nil {
				return e
			}
			if _, e := tx.ExecContext(cleanup, "UPDATE m01_guard SET block_until_ms=max(block_until_ms,?) WHERE source=?", now+hourMS, r.job.Source); e != nil {
				return e
			}
			return finishDeep(cleanup, tx, r.job, "failed", "seal_publication_failed", now)
		})
		return deepReservation{}, errors.Join(fmt.Errorf("%w: seal publication failed", ErrBlocked), settle)
	}
	return r, nil
}

func (s *Store) confirmDeep(ctx context.Context, l lease, r deepReservation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		j, err := checkDeepLease(ctx, tx, l, now)
		if err != nil {
			return err
		}
		if j.StopRequested || j.Page != r.job.Page || j.Cursor != r.job.Cursor || now < r.at || now-r.at > 10000 {
			return ErrBlocked
		}
		a, err := authorization(ctx, tx, j.Source, j.SourceID, j.Endpoint, now, s.policy)
		if err != nil {
			return err
		}
		if !a.Allowed {
			return ErrBlocked
		}
		if j.Source == Binance {
			p, err := rankPriority(ctx, tx, now)
			if err != nil {
				return err
			}
			if p {
				return ErrBlocked
			}
		}
		g, err := readSourceGuard(ctx, tx, j.Source)
		if err != nil {
			return err
		}
		if g.seal != r.id || g.blocked || now < g.lastClock || now < g.blockUntil || now < g.ready {
			return ErrBlocked
		}
		var ok bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM m01_request r JOIN m01_deep_attempt a ON a.request_id=r.id
 WHERE r.id=? AND a.job_id=? AND a.generation=? AND a.page=? AND a.cursor=? AND r.source=? AND r.endpoint=? AND r.outcome='reserved')`, r.id, j.ID, l.generation, j.Page, j.Cursor, j.Source, j.Endpoint).Scan(&ok); err != nil {
			return err
		}
		if !ok {
			return ErrBlocked
		}
		return s.verifyHandoff(g)
	})
}

// All deep requests are issued by this page-level dispatcher, not by query,
// enqueue, plan, pause/resume, or individual endpoint helpers.
// deepJobFailure is emitted only after commitDeep and the terminal job read
// have both succeeded. A storage, lease or reservation error must not be
// mistaken for a recoverable upstream pagination failure.
type deepJobFailure struct {
	jobID  string
	reason string
}

func (e *deepJobFailure) Error() string {
	return fmt.Sprintf("deep job failed: %s", e.reason)
}

type DeepTick struct {
	Job    *DeepJob
	Reason string
}

func (s *Store) DeepOnce(ctx context.Context, source string) (DeepTick, error) {
	send, close := newDeepSender()
	defer close()
	return s.deepOnce(ctx, source, send)
}
func (s *Store) deepOnce(ctx context.Context, source string, send deepSender) (DeepTick, error) {
	if source != Binance && source != Radar || send == nil {
		return DeepTick{}, fmt.Errorf("unknown source or missing transport")
	}
	if _, err := s.RecoverDeep(ctx); err != nil {
		return DeepTick{}, err
	}
	l, j, err := s.claimDeep(ctx, source)
	if err != nil {
		return DeepTick{}, err
	}
	if j.ID == "" {
		return DeepTick{Reason: "no_due_authorized_page_or_ranking_priority"}, nil
	}
	r, err := s.reserveDeep(ctx, l)
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		due := s.clock.Now().UnixMilli() + 60000
		reason := "request_blocked"
		var w *WaitError
		if errors.As(err, &w) {
			due = w.UntilMS
			reason = w.Reason
		}
		current, readErr := s.DeepJob(cleanup, j.ID)
		if readErr != nil {
			return DeepTick{Job: &j}, errors.Join(err, readErr)
		}
		if current.State == "running" {
			releaseErr := s.releaseDeep(cleanup, l, reason, due)
			current, readErr = s.DeepJob(cleanup, j.ID)
			if releaseErr != nil || readErr != nil {
				return DeepTick{Job: &current, Reason: reason}, errors.Join(err, releaseErr, readErr)
			}
		}
		if w != nil {
			return DeepTick{Job: &current, Reason: reason}, nil
		}
		return DeepTick{Job: &current, Reason: reason}, err
	}
	var res response
	if err := s.confirmDeep(ctx, l, r); err != nil {
		res.reason = "pre_send_fence_rejected"
	} else {
		res = send(ctx, r.request)
	}
	cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	reason, err := s.commitDeep(cleanup, l, r, res)
	current, readErr := s.DeepJob(cleanup, j.ID)
	out := DeepTick{Job: &current, Reason: reason}
	if err != nil || readErr != nil {
		return out, errors.Join(err, readErr)
	}
	if current.State == "failed" {
		return out, &deepJobFailure{jobID: current.ID, reason: current.Reason}
	}
	return out, nil
}

func (s *Store) commitDeep(ctx context.Context, l lease, r deepReservation, res response) (string, error) {
	reason := res.reason
	var p deepPage
	if reason == "" {
		if res.status != 200 {
			reason = "http_failure"
		} else {
			var err error
			p, err = parseDeep(r.job, res.raw)
			if err != nil {
				reason = "invalid_deep_response"
			}
		}
	}
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		var outcome, job, source, endpoint, cursor string
		var gen int64
		var page int
		if err := tx.QueryRowContext(ctx, `SELECT r.outcome,a.job_id,r.source,r.endpoint,a.generation,a.page,a.cursor
 FROM m01_request r JOIN m01_deep_attempt a ON a.request_id=r.id WHERE r.id=?`, r.id).Scan(&outcome, &job, &source, &endpoint, &gen, &page, &cursor); err != nil {
			return err
		}
		if (outcome != "reserved" && outcome != "unknown") || job != l.job || gen != l.generation || page != r.job.Page || cursor != r.job.Cursor || source != r.job.Source || endpoint != r.job.Endpoint {
			return ErrConflict
		}
		g, err := readSourceGuard(ctx, tx, source)
		if err != nil {
			return err
		}
		var hash *string
		if res.raw != nil {
			h := digest(res.raw)
			hash = &h
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_payload VALUES(?,?) ON CONFLICT(hash) DO NOTHING", h, res.raw); err != nil {
				return err
			}
			var saved []byte
			if err := tx.QueryRowContext(ctx, "SELECT raw FROM m01_payload WHERE hash=?", h).Scan(&saved); err != nil {
				return err
			}
			if !bytes.Equal(saved, res.raw) {
				return ErrConflict
			}
		}
		j, leaseErr := checkDeepLease(ctx, tx, l, now)
		late := outcome == "unknown" || errors.Is(leaseErr, ErrLease)
		if leaseErr != nil && !late {
			return leaseErr
		}
		if late {
			reason = "late_or_expired_response"
		} else if j.Page != page || j.Cursor != cursor || g.seal != r.id || now < r.at || now < g.lastClock || now-j.CreatedMS > s.policy.MaxBatchAge.Milliseconds() {
			reason = "stale_deep_reservation"
		}
		// A new publication/failed coverage may revoke authority while the HTTP
		// request is in flight. Preserve the response but never advance coverage.
		if reason == "" {
			if err := s.verifyHandoff(g); err != nil {
				reason = "handoff_changed_after_send"
			}
		}
		if reason == "" {
			a, err := authorization(ctx, tx, source, j.SourceID, endpoint, now, s.policy)
			if err != nil {
				return err
			}
			if !a.Allowed {
				reason = "authorization_revoked_after_send"
			}
		}
		if reason == "" {
			for _, rec := range p.records {
				var seen bool
				if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM m01_deep_observation o JOIN m01_deep_attempt a ON a.request_id=o.request_id WHERE a.job_id=? AND o.source_id=? AND o.kind=? AND o.record_key=?)", job, rec.id, rec.kind, rec.key).Scan(&seen); err != nil {
					return err
				}
				if seen {
					reason = "cross_page_duplicate"
					break
				}
			}
		}
		if reason != "" {
			// Access errors always protect the source. Late responses may add
			// restrictions but cannot reset a newer job/guard.
			until, blocked, failures := g.blockUntil, g.blocked, g.failures
			if res.reason != "pre_send_fence_rejected" {
				until, blocked, failures = failureBackoff(now, g, res.status, res.retry)
			}
			if _, err := tx.ExecContext(ctx, "UPDATE m01_guard SET block_until_ms=?,blocked=?,failures=?,last_clock_ms=max(last_clock_ms,?) WHERE source=?", until, blocked, failures, now, source); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, "UPDATE m01_request SET outcome='failed',http_status=?,response_hash=?,finished_ms=?,reason=? WHERE id=?", res.status, hash, now, reason, r.id); err != nil {
				return err
			}
			if source == Radar && endpoint == "traders" && res.reason != "pre_send_fence_rejected" {
				if _, err := tx.ExecContext(ctx, "UPDATE m01_radar_status SET healthy=0 WHERE id=1"); err != nil {
					return err
				}
			}
			if !late {
				return finishDeep(ctx, tx, j, "failed", reason, now)
			}
			return nil
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_request SET outcome='success',http_status=?,response_hash=?,finished_ms=? WHERE id=?", res.status, hash, now, r.id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_guard SET failures=0,last_clock_ms=? WHERE source=?", now, source); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO m01_deep_page(job_id,page,request_id,total,count,cursor,observed_ms,boundary_risk) VALUES(?,?,?,?,?,?,?,?)`, j.ID, page, r.id, p.total, len(p.records), p.nextCursor, now, p.boundaryRisk); err != nil {
			return err
		}
		for _, rec := range p.records {
			if source == Radar {
				if err := qualifyRadar(ctx, tx, r.id, rec, now); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO m01_deep_revision VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING`, source, rec.id, rec.kind, rec.key, rec.hash, r.id, rec.path, rec.sourceTime, now); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO m01_deep_observation VALUES(?,?,?,?,?,?,?,?)`, r.id, rec.path, source, rec.id, rec.kind, rec.key, rec.hash, now); err != nil {
				return err
			}
		}
		if p.radarList {
			if err := publishRadar(ctx, tx, r.id, p, now); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_deep_job SET page=page+1,cursor=?,first_total=coalesce(first_total,?),row_count=row_count+? WHERE id=?", p.nextCursor, p.total, len(p.records), job); err != nil {
			return err
		}
		if source == Binance && endpoint == "orders" && p.complete && page > 1 {
			var risk bool
			if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM m01_deep_page WHERE job_id=? AND boundary_risk=1)", job).Scan(&risk); err != nil {
				return err
			}
			if risk {
				p.complete = false
				p.partial = "order_boundary_unproven"
			}
		}
		if p.complete {
			if err := updateWatermark(ctx, tx, j, now); err != nil {
				return err
			}
			reason = "complete"
			return finishDeep(ctx, tx, j, "complete", reason, now)
		}
		if p.partial != "" || j.Used >= j.Budget {
			reason = p.partial
			if reason == "" {
				reason = "page_budget_exhausted"
			}
			return finishDeep(ctx, tx, j, "partial", reason, now)
		}
		state := "pending"
		if j.StopRequested {
			state = "paused"
		}
		reason = "page_committed"
		_, err = tx.ExecContext(ctx, "UPDATE m01_deep_job SET state=?,owner=NULL,lease_until_ms=NULL,due_ms=?,reason=? WHERE id=?", state, now, reason, job)
		return err
	})
	return reason, err
}

func qualifyRadar(ctx context.Context, tx *sql.Tx, request string, r deepRecord, now int64) error {
	// Every parsed row is either direct numeric trader identity or a nested
	// position of a validated direct trader. Cross-source/alias never qualifies.
	if !radarID(r.id) {
		return ErrConflict
	}
	var prior string
	err := tx.QueryRowContext(ctx, "SELECT qualification FROM m01_member WHERE source=? AND source_id=?", Radar, r.id).Scan(&prior)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if prior == "historical_verified" {
		return nil
	}
	proof := request + ":" + r.path
	if _, err := tx.ExecContext(ctx, `INSERT INTO m01_member(source,source_id,stable_id,qualification,proof_ref,qualified_at_ms)
 VALUES(?,?,?,'historical_verified',?,?) ON CONFLICT(source,source_id) DO UPDATE SET qualification='historical_verified',proof_ref=excluded.proof_ref,qualified_at_ms=excluded.qualified_at_ms`, Radar, r.id, stableID(Radar, r.id), proof, now); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO m01_radar_event VALUES(?,?,'historical_qualified',?) ON CONFLICT DO NOTHING", request, r.id, now)
	return err
}

func publishRadar(ctx context.Context, tx *sql.Tx, request string, p deepPage, now int64) error {
	// Presence is an observation, not an assertion of full coverage/availability.
	present := map[string]bool{}
	for _, r := range p.records {
		if r.kind == "trader" {
			present[r.id] = true
		}
	}
	rows, err := tx.QueryContext(ctx, "SELECT source_id,present FROM m01_radar_activity")
	if err != nil {
		return err
	}
	previous := map[string]bool{}
	for rows.Next() {
		var id string
		var old bool
		if err := rows.Scan(&id, &old); err != nil {
			rows.Close()
			return err
		}
		previous[id] = old
		if len(previous) > 100000 {
			rows.Close()
			return fmt.Errorf("radar activity bound")
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE m01_radar_activity SET present=0,request_id=?,observed_ms=?", request, now); err != nil {
		return err
	}
	for id := range present {
		if _, err := tx.ExecContext(ctx, `INSERT INTO m01_radar_activity VALUES(?,1,?,?) ON CONFLICT(source_id) DO UPDATE SET present=1,request_id=excluded.request_id,observed_ms=excluded.observed_ms`, id, request, now); err != nil {
			return err
		}
		prior, ok := previous[id]
		kind := ""
		if !ok {
			kind = "list_presence_confirmed"
		} else if !prior {
			kind = "list_return_observed"
		}
		if kind != "" {
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_radar_event VALUES(?,?,?,?)", request, id, kind, now); err != nil {
				return err
			}
		}
	}
	for id, prior := range previous {
		if prior && !present[id] {
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_radar_event VALUES(?,?,'list_not_observed',?)", request, id, now); err != nil {
				return err
			}
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE m01_radar_status SET request_id=?,observed_ms=?,healthy=1 WHERE id=1", request, now)
	return err
}

func updateWatermark(ctx context.Context, tx *sql.Tx, j DeepJob, now int64) error {
	// Watermarks indicate proven API traversal, never an exchange-wide
	// immutable snapshot. Only continuous time intervals advance order coverage.
	var start, end *int64
	if j.Endpoint == "orders" {
		start, end = j.WindowStartMS, j.WindowEndMS
		var from, through *int64
		err := tx.QueryRowContext(ctx, "SELECT covered_from_ms,covered_through_ms FROM m01_deep_watermark WHERE source=? AND source_id=? AND endpoint=?", j.Source, j.SourceID, j.Endpoint).Scan(&from, &through)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if from != nil && through != nil {
			if *start > *through || *end < *from {
				// This is useful independent evidence, not a continuous extension.
				start, end = from, through
			} else {
				lo, hi := min(*start, *from), max(*end, *through)
				start, end = &lo, &hi
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE m01_deep_gap SET resolved_by=? WHERE resolved_by IS NULL AND window_start_ms>=? AND window_end_ms<=? AND job_id IN
  (SELECT id FROM m01_deep_job WHERE source=? AND source_id=? AND endpoint=?)`, j.ID, j.WindowStartMS, j.WindowEndMS, j.Source, j.SourceID, j.Endpoint); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO m01_deep_watermark VALUES(?,?,?,?,?,?,?) ON CONFLICT(source,source_id,endpoint)
 DO UPDATE SET covered_from_ms=excluded.covered_from_ms,covered_through_ms=excluded.covered_through_ms,last_complete_ms=excluded.last_complete_ms,job_id=excluded.job_id`, j.Source, j.SourceID, j.Endpoint, start, end, now, j.ID)
	return err
}
