package collector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

type DeepSourceStatus struct {
	Source                     string
	HandoffReady, GuardBlocked bool
	Reason                     string
	RequestsLastHour           int
	MinIntervalMS              *int64
	HourlyLimit                *int
	EndpointLimits             map[string]int
	EndpointUsedLastHour       map[string]int
	BlockUntilMS, ReadyMS      *int64
	ActivityHealthy            bool
	ActivityObservedMS         *int64
	AuthorizedRadar            int
	Jobs                       map[string]int
	UnresolvedGaps             int
	Revisions, Observations    int
}

func (s *Store) DeepStatus(ctx context.Context, source string) (DeepSourceStatus, error) {
	out := DeepSourceStatus{Source: source, EndpointLimits: map[string]int{}, EndpointUsedLastHour: map[string]int{}, Jobs: map[string]int{}}
	if source != Binance && source != Radar {
		return out, fmt.Errorf("unknown source")
	}
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		now := s.clock.Now().UnixMilli()
		g, err := readSourceGuard(ctx, c, source)
		if errors.Is(err, sql.ErrNoRows) {
			out.GuardBlocked = true
			out.Reason = "old_guard_not_transferred"
		} else if err != nil {
			return err
		} else {
			out.MinIntervalMS, out.HourlyLimit, out.BlockUntilMS, out.ReadyMS = &g.interval, &g.limit, &g.blockUntil, &g.ready
			out.GuardBlocked = g.blocked || now < g.lastClock || now < g.blockUntil || now < g.ready
			switch {
			case g.blocked:
				out.Reason = "access_restriction"
			case now < g.lastClock:
				out.Reason = "clock_rollback"
			case now < g.ready:
				out.Reason = "handoff_cooldown"
			case now < g.blockUntil:
				out.Reason = "source_cooldown"
			default:
				if err := s.verifyHandoff(g); err != nil {
					out.GuardBlocked = true
					out.Reason = err.Error()
				} else {
					out.HandoffReady = true
				}
			}
			var cfg oldConfig
			if err := json.Unmarshal(g.config, &cfg); err != nil {
				return err
			}
			family := "binance"
			if source == Radar {
				family = Radar
			}
			for k, v := range cfg.Endpoints[family] {
				out.EndpointLimits[k] = min(v, g.limit)
			}
			if source == Binance {
				out.EndpointLimits[Ranking] = g.endpointLimit
			}
		}
		var legacy int
		rows, err := c.QueryContext(ctx, "SELECT endpoint,count(*) FROM m01_request WHERE source=? AND at_ms>? GROUP BY endpoint", source, now-hourMS)
		if err != nil {
			return err
		}
		for rows.Next() {
			var k string
			var n int
			if err := rows.Scan(&k, &n); err != nil {
				rows.Close()
				return err
			}
			out.RequestsLastHour += n
			if k == "legacy" {
				legacy = n
			} else {
				out.EndpointUsedLastHour[k] = n
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for endpoint := range out.EndpointLimits {
			out.EndpointUsedLastHour[endpoint] += legacy
		}
		if source == Radar {
			if err := c.QueryRowContext(ctx, "SELECT healthy,observed_ms FROM m01_radar_status WHERE id=1").Scan(&out.ActivityHealthy, &out.ActivityObservedMS); err != nil {
				return err
			}
			out.ActivityHealthy = out.ActivityHealthy && radarFresh(out.ActivityObservedMS, now)
			if out.ActivityHealthy {
				if err := c.QueryRowContext(ctx, `SELECT count(*) FROM m01_radar_activity a JOIN m01_radar_status s ON s.request_id=a.request_id JOIN m01_member m ON m.source='911quant' AND m.source_id=a.source_id WHERE a.present=1 AND m.qualification='historical_verified'`).Scan(&out.AuthorizedRadar); err != nil {
					return err
				}
			}
		} else {
			if err := c.QueryRowContext(ctx, "SELECT healthy,published_ms FROM m01_source_status WHERE source=?", source).Scan(&out.ActivityHealthy, &out.ActivityObservedMS); err != nil {
				return err
			}
			out.ActivityHealthy = out.ActivityHealthy && fresh(out.ActivityObservedMS, now, s.policy)
		}
		rows, err = c.QueryContext(ctx, "SELECT state,count(*) FROM m01_deep_job WHERE source=? GROUP BY state", source)
		if err != nil {
			return err
		}
		for rows.Next() {
			var k string
			var n int
			if err := rows.Scan(&k, &n); err != nil {
				rows.Close()
				return err
			}
			out.Jobs[k] = n
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_deep_gap g JOIN m01_deep_job j ON j.id=g.job_id WHERE j.source=? AND g.resolved_by IS NULL", source).Scan(&out.UnresolvedGaps); err != nil {
			return err
		}
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_deep_revision WHERE source=?", source).Scan(&out.Revisions); err != nil {
			return err
		}
		return c.QueryRowContext(ctx, "SELECT count(*) FROM m01_deep_observation WHERE source=?", source).Scan(&out.Observations)
	})
	return out, err
}

func (s *Store) DeepJobs(ctx context.Context, source string, limit int) ([]DeepJob, error) {
	if (source != Binance && source != Radar) || limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("unknown source or limit")
	}
	var out []DeepJob
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		rows, err := c.QueryContext(ctx, deepSelect+" WHERE source=? ORDER BY created_ms DESC,id LIMIT ?", source, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			j, err := scanDeep(rows)
			if err != nil {
				return err
			}
			out = append(out, j)
		}
		return rows.Err()
	})
	return out, err
}

type DeepGap struct {
	JobID, SourceID, Endpoint, Reason string
	WindowStartMS, WindowEndMS        *int64
	RecordedMS                        int64
	ResolvedBy                        *string
}

func (s *Store) DeepGaps(ctx context.Context, source string, limit int) ([]DeepGap, error) {
	if (source != Binance && source != Radar) || limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("unknown source or limit")
	}
	var out []DeepGap
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		rows, err := c.QueryContext(ctx, `SELECT j.id,j.source_id,j.endpoint,g.reason,g.window_start_ms,g.window_end_ms,g.recorded_ms,g.resolved_by
 FROM m01_deep_gap g JOIN m01_deep_job j ON j.id=g.job_id WHERE j.source=? ORDER BY g.recorded_ms DESC,j.id LIMIT ?`, source, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var g DeepGap
			if err := rows.Scan(&g.JobID, &g.SourceID, &g.Endpoint, &g.Reason, &g.WindowStartMS, &g.WindowEndMS, &g.RecordedMS, &g.ResolvedBy); err != nil {
				return err
			}
			out = append(out, g)
		}
		return rows.Err()
	})
	return out, err
}

type DeepAudit struct {
	Job                                                                DeepJob
	Attempts, SuccessfulPages, VerifiedObservations, VerifiedRevisions int
	CoverageFromMS, CoverageThroughMS                                  *int64
	GapReason                                                          *string
}

// Audit one job against saved raw request/response, page cursor and every
// indexed observation. No remote IO, no new qualification. Failed response
// hashes are also checked but failed pages are never treated as coverage.
func (s *Store) AuditDeep(ctx context.Context, id string) (DeepAudit, error) {
	var out DeepAudit
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		var err error
		out, err = auditDeep(ctx, c, id)
		return err
	})
	return out, err
}

func auditDeep(ctx context.Context, c queryer, id string) (DeepAudit, error) {
	var out DeepAudit
	err := func() error {
		j, err := scanDeep(c.QueryRowContext(ctx, deepSelect+" WHERE id=?", id))
		if err != nil {
			return err
		}
		out.Job = j
		rows, err := c.QueryContext(ctx, `SELECT r.id,r.source,r.endpoint,r.generation,r.page,r.outcome,r.request_json,r.response_hash,p.raw,a.generation,a.page,a.cursor
	 FROM m01_deep_attempt a JOIN m01_request r ON r.id=a.request_id LEFT JOIN m01_payload p ON p.hash=r.response_hash WHERE a.job_id=? ORDER BY a.page,r.at_ms,r.id`, id)
		if err != nil {
			return err
		}
		type receipt struct {
			id, source, endpoint, outcome, cursor string
			gen, attemptGen                       int64
			page, attemptPage                     int
			req, raw                              []byte
			hash                                  *string
		}
		var receipts []receipt
		// Bound total memory to a single response by reading only linkage below.
		for rows.Next() {
			var r receipt
			if err := rows.Scan(&r.id, &r.source, &r.endpoint, &r.gen, &r.page, &r.outcome, &r.req, &r.hash, &r.raw, &r.attemptGen, &r.attemptPage, &r.cursor); err != nil {
				rows.Close()
				return err
			}
			if r.hash != nil && digest(r.raw) != *r.hash {
				rows.Close()
				return ErrConflict
			}
			r.raw = nil
			receipts = append(receipts, r)
			if len(receipts) > 100 {
				rows.Close()
				return ErrConflict
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(receipts) != j.Used {
			return fmt.Errorf("attempt count mismatch")
		}
		out.Attempts = len(receipts)
		expected := j
		expected.Page = 1
		expected.Cursor = ""
		expected.RowCount = 0
		expected.FirstTotal = nil
		unique := map[string]bool{}
		for _, r := range receipts {
			if r.source != j.Source || r.endpoint != j.Endpoint || r.page != r.attemptPage || r.gen != r.attemptGen || r.page != expected.Page || r.cursor != expected.Cursor {
				return ErrConflict
			}
			req, err := deepRequest(expected)
			if err != nil {
				return err
			}
			rawReq, err := json.Marshal(req)
			if err != nil || string(rawReq) != string(r.req) {
				return fmt.Errorf("request readback mismatch")
			}
			if r.outcome != "success" {
				continue
			}
			if r.hash == nil {
				return ErrConflict
			}
			var raw []byte
			if err := c.QueryRowContext(ctx, "SELECT raw FROM m01_payload WHERE hash=?", *r.hash).Scan(&raw); err != nil {
				return err
			}
			p, err := parseDeep(expected, raw)
			if err != nil {
				return err
			}
			var n int
			var total *int
			var cursor, request string
			var risk bool
			var observedMS int64
			if err := c.QueryRowContext(ctx, "SELECT request_id,total,count,cursor,boundary_risk,observed_ms FROM m01_deep_page WHERE job_id=? AND page=?", id, r.page).Scan(&request, &total, &n, &cursor, &risk, &observedMS); err != nil {
				return err
			}
			if request != r.id || !sameInt(total, p.total) || n != len(p.records) || cursor != p.nextCursor || risk != p.boundaryRisk {
				return ErrConflict
			}
			var observed int
			if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_deep_observation WHERE request_id=?", r.id).Scan(&observed); err != nil || observed != len(p.records) {
				return ErrConflict
			}
			for _, rec := range p.records {
				var ok bool
				if err := c.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM m01_deep_observation o JOIN m01_deep_revision d ON d.source=o.source AND d.source_id=o.source_id AND d.kind=o.kind AND d.record_key=o.record_key AND d.content_hash=o.content_hash
	 WHERE o.request_id=? AND o.path=? AND o.source=? AND o.source_id=? AND o.kind=? AND o.record_key=? AND o.content_hash=? AND o.observed_ms=?
	 AND (d.first_request<>o.request_id OR d.first_path<>o.path OR d.source_time IS ?)
	 AND EXISTS(SELECT 1 FROM m01_deep_observation first WHERE first.request_id=d.first_request AND first.path=d.first_path
	 AND first.source=d.source AND first.source_id=d.source_id AND first.kind=d.kind AND first.record_key=d.record_key AND first.content_hash=d.content_hash AND first.observed_ms=d.first_observed_ms))`, r.id, rec.path, j.Source, rec.id, rec.kind, rec.key, rec.hash, observedMS, rec.sourceTime).Scan(&ok); err != nil || !ok {
					return ErrConflict
				}
				k := rec.id + "\x00" + rec.kind + "\x00" + rec.key + "\x00" + rec.hash
				unique[k] = true
				out.VerifiedObservations++
			}
			out.SuccessfulPages++
			expected.Page++
			expected.Cursor = p.nextCursor
			expected.RowCount += n
			if expected.FirstTotal == nil {
				expected.FirstTotal = p.total
			}
		}
		out.VerifiedRevisions = len(unique)
		if expected.Page != j.Page || expected.Cursor != j.Cursor || expected.RowCount != j.RowCount || !sameInt(expected.FirstTotal, j.FirstTotal) {
			return fmt.Errorf("job progress mismatch")
		}
		err = c.QueryRowContext(ctx, "SELECT covered_from_ms,covered_through_ms FROM m01_deep_watermark WHERE source=? AND source_id=? AND endpoint=?", j.Source, j.SourceID, j.Endpoint).Scan(&out.CoverageFromMS, &out.CoverageThroughMS)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		err = c.QueryRowContext(ctx, "SELECT reason FROM m01_deep_gap WHERE job_id=?", id).Scan(&out.GapReason)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		return nil
	}()
	return out, err
}
func sameInt(a, b *int) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
