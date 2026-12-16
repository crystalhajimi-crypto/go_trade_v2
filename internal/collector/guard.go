package collector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

type guard struct {
	source         string
	config         []byte
	root           string
	stateHash      string
	configHash     string
	interval       int64
	limit          int
	endpointLimit  int
	rankingReserve int
	ready          int64
	lastClock      int64
	blockUntil     int64
	blocked        bool
	failures       int
	seal           string
}

func readGuard(ctx context.Context, q queryer) (guard, error) {
	return readSourceGuard(ctx, q, Binance)
}

func readSourceGuard(ctx context.Context, q queryer, source string) (guard, error) {
	g := guard{source: source}
	reserve := 0
	err := q.QueryRowContext(ctx, `SELECT root,state_hash,config_hash,min_interval_ms,hourly_limit,endpoint_limit,
ranking_reserve,ready_ms,last_clock_ms,block_until_ms,blocked,failures,seal,legacy_config FROM m01_guard WHERE source=?`, source).Scan(
		&g.root, &g.stateHash, &g.configHash, &g.interval, &g.limit, &g.endpointLimit, &g.rankingReserve,
		&g.ready, &g.lastClock, &g.blockUntil, &g.blocked, &g.failures, &g.seal, &g.config)
	if source == Binance {
		reserve = min(g.limit, jobBudget)
	}
	if err == nil && (g.interval < 5000 || g.interval > hourMS || g.limit < 1 || g.limit > 500 ||
		g.endpointLimit < 1 || g.endpointLimit > g.limit || g.rankingReserve != reserve ||
		digest(g.config) != g.configHash || g.ready < 0 || g.lastClock < 0 || g.blockUntil < 0 || g.failures < 0 || len(g.seal) != 48) {
		return g, fmt.Errorf("%w: invalid stored guard settings", ErrBlocked)
	}
	if err == nil {
		var cfg oldConfig
		if err := json.Unmarshal(g.config, &cfg); err != nil {
			return g, err
		}
		c := cfg.guardConfig
		if cfg.Binance != nil {
			c = *cfg.Binance
		}
		endpoint := c.HourlyLimit
		if source == Radar {
			if cfg.Radar == nil {
				return g, ErrBlocked
			}
			c = *cfg.Radar
			endpoint = c.HourlyLimit
		} else if n, ok := cfg.Endpoints["binance"][Ranking]; ok {
			endpoint = min(endpoint, n)
		}
		if g.interval != int64(c.IntervalSeconds)*1000 || g.limit != c.HourlyLimit || g.endpointLimit != endpoint {
			return g, fmt.Errorf("%w: guard config mismatch", ErrBlocked)
		}
	}
	return g, err
}

type WaitError struct {
	UntilMS int64
	Reason  string
}

func (e *WaitError) Error() string {
	return fmt.Sprintf("collection deferred: %s until %s", e.Reason, time.UnixMilli(e.UntilMS).UTC().Format(time.RFC3339))
}

type reservation struct {
	id         string
	page       int
	generation int64
	job        string
	at         int64
	request    []byte
}

// budgetAdmission computes one shared source debit, endpoint ceiling and
// reserved ranking capacity. Legacy unclassified debits count against every
// endpoint for their rolling lifetime. Unknown requests remain charged.
func budgetAdmission(ctx context.Context, tx *sql.Tx, g guard, endpoint string, now int64) error {
	var last *int64
	if err := tx.QueryRowContext(ctx, "SELECT max(at_ms) FROM m01_request WHERE source=?", g.source).Scan(&last); err != nil {
		return err
	}
	if last != nil {
		if *last > now {
			return fmt.Errorf("%w: future request timestamp", ErrBlocked)
		}
		if *last+g.interval > now {
			return &WaitError{UntilMS: *last + g.interval, Reason: "request_interval"}
		}
	}
	limit := g.limit
	if endpoint != Ranking {
		limit -= g.rankingReserve
	}
	if limit <= 0 {
		return fmt.Errorf("%w: ranking capacity reserved", ErrBlocked)
	}
	check := func(where string, args []any, ceiling int, reason string) error {
		var used int
		query := " FROM m01_request WHERE source=? AND at_ms>?" + where
		if err := tx.QueryRowContext(ctx, "SELECT count(*)"+query, args...).Scan(&used); err != nil {
			return err
		}
		if used < ceiling {
			return nil
		}
		var oldest int64
		args = append(args, used-ceiling)
		if err := tx.QueryRowContext(ctx, "SELECT at_ms"+query+" ORDER BY at_ms,id LIMIT 1 OFFSET ?", args...).Scan(&oldest); err != nil {
			return err
		}
		return &WaitError{UntilMS: oldest + hourMS, Reason: reason}
	}
	if err := check("", []any{g.source, now - hourMS}, limit, "source_hourly_limit"); err != nil {
		return err
	}
	if endpoint == Ranking {
		return check(" AND endpoint IN (?, 'legacy')", []any{g.source, now - hourMS, endpoint}, g.endpointLimit, "ranking_hourly_limit")
	}
	var cfg oldConfig
	if err := json.Unmarshal(g.config, &cfg); err != nil {
		return err
	}
	family := "binance"
	if g.source == Radar {
		family = Radar
	}
	ceiling, ok := cfg.Endpoints[family][endpoint]
	if !ok || ceiling < 1 || ceiling > 500 {
		return fmt.Errorf("%w: unknown endpoint budget", ErrBlocked)
	}
	return check(" AND endpoint IN (?, 'legacy')", []any{g.source, now - hourMS, endpoint}, min(ceiling, g.limit), "endpoint_hourly_limit")
}

// admitSource is shared by every actual HTTP reservation (ranking and deep).
func (s *Store) admitSource(ctx context.Context, tx *sql.Tx, source, endpoint string, now int64) (guard, error) {
	g, err := readSourceGuard(ctx, tx, source)
	if errors.Is(err, sql.ErrNoRows) {
		return g, fmt.Errorf("%w: old guard not transferred", ErrBlocked)
	}
	if err != nil {
		return g, err
	}
	if now < g.lastClock {
		return g, fmt.Errorf("%w: clock moved backwards", ErrBlocked)
	}
	if err := s.verifyHandoff(g); err != nil {
		return g, err
	}
	if g.blocked {
		return g, fmt.Errorf("%w: inherited or access-restriction block", ErrBlocked)
	}
	if now < g.ready {
		return g, &WaitError{UntilMS: g.ready, Reason: "handoff_cooldown"}
	}
	if g.blockUntil > now {
		return g, &WaitError{UntilMS: g.blockUntil, Reason: "source_cooldown"}
	}
	var inflight bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM m01_request WHERE source=? AND outcome='reserved')", source).Scan(&inflight); err != nil {
		return g, err
	}
	if inflight {
		return g, fmt.Errorf("%w: unresolved in-flight request", ErrBlocked)
	}
	return g, budgetAdmission(ctx, tx, g, endpoint, now)
}

// reserveRanking is the only path to the actual B-batch HTTP adapter. It
// verifies lease, page, source/activity authorization, old guard exclusion,
// task budget and shared budget in one IMMEDIATE transaction. Send is allowed
// only after the external seal records the committed reservation.
func (s *Store) reserveRanking(ctx context.Context, l lease) (reservation, error) {
	var r reservation
	var previous guard
	id, err := randomID()
	if err != nil {
		return r, err
	}
	err = s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		j, err := checkLease(ctx, tx, l, now)
		if err != nil {
			return err
		}
		if j.StopRequested {
			return fmt.Errorf("%w: pause requested", ErrBlocked)
		}
		if j.NextPage < 1 || j.NextPage > Pages || j.Used >= j.Budget {
			return fmt.Errorf("%w: invalid page or task budget exhausted", ErrBlocked)
		}
		if j.Used > 0 && (now < j.CreatedMS || now-j.CreatedMS > s.policy.MaxBatchAge.Milliseconds()) {
			return fmt.Errorf("%w: batch age exceeded", ErrConflict)
		}
		auth, err := authorization(ctx, tx, Binance, "", Ranking, now, s.policy)
		if err != nil {
			return err
		}
		if !auth.Allowed {
			return fmt.Errorf("%w: %s", ErrBlocked, auth.Reason)
		}
		g, err := s.admitSource(ctx, tx, Binance, Ranking, now)
		if err != nil {
			return err
		}
		raw, err := rankingRequest(j.NextPage)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO m01_request(id,source,job_id,generation,endpoint,page,at_ms,request_json,outcome)
VALUES(?,?,?,?,?,?,?,?,'reserved')`, id, Binance, j.ID, l.generation, Ranking, j.NextPage, now, raw); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE m01_rank_job SET created_ms=CASE WHEN used=0 THEN ? ELSE created_ms END,
used=used+1 WHERE id=?`, now, j.ID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_guard SET seal=?,last_clock_ms=? WHERE source=?", id, now, Binance); err != nil {
			return err
		}
		previous = g
		r = reservation{id: id, page: j.NextPage, generation: l.generation, job: j.ID, at: now, request: raw}
		return nil
	})
	if err != nil {
		return reservation{}, err
	}
	if err := s.publishSeal(previous, id); err != nil {
		// Keep charged reservation and fail closed. Recovery cannot overwrite
		// a mismatched external seal.
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		settleErr := s.db.Write(cleanup, func(tx *sql.Tx) error {
			now := s.clock.Now().UnixMilli()
			if _, e := tx.ExecContext(cleanup, "UPDATE m01_request SET outcome='unknown',finished_ms=?,reason='seal_publication_failed' WHERE id=? AND outcome='reserved'", now, id); e != nil {
				return e
			}
			if _, e := tx.ExecContext(cleanup, "UPDATE m01_guard SET block_until_ms=max(block_until_ms,?) WHERE source=?", now+hourMS, Binance); e != nil {
				return e
			}
			return stopFailed(cleanup, tx, r.job, "seal_publication_failed")
		})
		return reservation{}, errors.Join(fmt.Errorf("%w: seal publication failed: %v", ErrBlocked, err), settleErr)
	}
	return r, nil
}

func failureBackoff(now int64, g guard, status int, retry string) (until int64, blocked bool, failures int) {
	failures = min(g.failures+1, 1000000)
	until, blocked = g.blockUntil, g.blocked
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusTeapot:
		blocked = true
	case http.StatusTooManyRequests:
		until = max(until, now+hourMS)
		if seconds, err := strconv.ParseInt(retry, 10, 64); err == nil {
			if seconds > 31536000 {
				blocked = true
			} else if seconds >= 0 {
				until = max(until, now+seconds*1000)
			}
		} else if at, err := http.ParseTime(retry); err == nil {
			until = max(until, at.UnixMilli())
		}
	default:
		delay := int64(time.Minute / time.Millisecond)
		for i := 1; i < min(failures, 7); i++ {
			delay *= 2
		}
		until = max(until, now+min(hourMS, delay))
	}
	return
}

// Recheck the committed permit immediately before transmission. A lost lease,
// pause, changed old marker, cancellation or clock rollback never sends a page.
func (s *Store) confirmSend(ctx context.Context, l lease, r reservation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		j, err := checkLease(ctx, tx, l, now)
		if err != nil {
			return err
		}
		if j.StopRequested || j.NextPage != r.page || now < r.at || now-r.at > (10*time.Second).Milliseconds() {
			return fmt.Errorf("%w: reservation no longer current", ErrBlocked)
		}
		g, err := readGuard(ctx, tx)
		if err != nil {
			return err
		}
		if g.seal != r.id || g.blocked || now < g.lastClock || now < g.blockUntil || now < g.ready {
			return ErrBlocked
		}
		var reserved bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM m01_request WHERE id=? AND job_id=? AND generation=? AND outcome='reserved')", r.id, l.job, l.generation).Scan(&reserved); err != nil {
			return err
		}
		if !reserved {
			return ErrBlocked
		}
		return s.verifyHandoff(g)
	})
}
