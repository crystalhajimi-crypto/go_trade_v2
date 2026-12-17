package collector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

type Member struct {
	Source          string
	ID              string
	Qualification   string
	ProofRef        string
	QualifiedAtMS   *int64
	Membership      string
	Rank            *int
	Activity        string
	Out100MS        *int64
	Out1000MS       *int64
	LastBatch       *string
	BackfillPending bool
}

type scanner interface {
	Scan(...any) error
}

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

const memberSelect = `SELECT source,source_id,qualification,proof_ref,qualified_at_ms,membership,
rank_number,activity,out100_ms,out1000_ms,last_batch,backfill_pending FROM m01_member`

func scanMember(row scanner) (Member, error) {
	var m Member
	err := row.Scan(&m.Source, &m.ID, &m.Qualification, &m.ProofRef, &m.QualifiedAtMS, &m.Membership, &m.Rank, &m.Activity, &m.Out100MS, &m.Out1000MS, &m.LastBatch, &m.BackfillPending)
	return m, err
}

func fresh(at *int64, now int64, p Policy) bool {
	return at != nil && now >= *at && now-*at <= p.MaxGap.Milliseconds()
}

// Independent provisional radar freshness is deliberately shorter than the
// Binance comparable ranking gap; an observed list is not a proof of activity
// throughout the interval.
func radarFresh(at *int64, now int64) bool {
	return at != nil && now >= *at && now-*at <= (30*time.Minute).Milliseconds()
}

type Authorization struct {
	Historical             bool
	Activity               string
	Allowed                bool
	Reason                 string
	Rank                   *int
	RuleVersion            int
	RemainingObservationMS *int64
}

func authorization(ctx context.Context, q queryer, source, id, capability string, now int64, p Policy) (Authorization, error) {
	out := Authorization{Activity: "unknown", Reason: "unverified_identity", RuleVersion: 1}
	if capability == Ranking && source == Binance && id == "" {
		out.Allowed, out.Reason = true, "ranking_discovery_only"
		return out, nil
	}
	switch capability {
	case "detail", "orders", "positions", "copiers", "funds", "traders", "events", "history", "trader_detail":
	default:
		out.Reason = "unsupported_capability"
		return out, nil
	}
	if source == Radar && id == "" && (capability == "traders" || capability == "events" || capability == "history") {
		out.Allowed, out.Reason = true, "radar_source_discovery_only"
		return out, nil
	}
	m, err := scanMember(q.QueryRowContext(ctx, memberSelect+" WHERE source=? AND source_id=?", source, id))
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	out.Historical = m.Qualification == "historical_verified"
	out.Rank = m.Rank
	if !out.Historical {
		out.Reason = m.Qualification
		return out, nil
	}
	if source == Radar {
		out.Reason = "independent_source_activity_not_confirmed"
		if capability != "trader_detail" && capability != "detail" && capability != "funds" && capability != "positions" {
			return out, nil
		}
		var present, healthy bool
		var observed *int64
		err := q.QueryRowContext(ctx, `SELECT a.present,s.healthy,s.observed_ms FROM m01_radar_activity a JOIN m01_radar_status s ON s.id=1 AND s.request_id=a.request_id WHERE a.source_id=?`, id).Scan(&present, &healthy, &observed)
		if errors.Is(err, sql.ErrNoRows) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if present && healthy && radarFresh(observed, now) {
			out.Allowed = true
			out.Activity = "core"
			out.Reason = "radar_current_list_observed"
		}
		return out, nil
	}
	if source != Binance || (capability != "detail" && capability != "funds" && capability != "orders" && capability != "positions" && capability != "copiers") {
		out.Reason = "unsupported_capability"
		return out, nil
	}
	var healthy bool
	var published *int64
	if err := q.QueryRowContext(ctx, "SELECT healthy,published_ms FROM m01_source_status WHERE source=?", source).Scan(&healthy, &published); err != nil {
		return out, err
	}
	if !healthy || !fresh(published, now, p) {
		out.Reason = "ranking_coverage_unknown"
		return out, nil
	}
	out.Activity = m.Activity
	switch m.Activity {
	case "core":
		out.Allowed = true
	case "observe100", "observe1000":
		var remaining *int64
		if m.Out100MS != nil {
			v := p.Observe100.Milliseconds() - *m.Out100MS
			remaining = &v
		}
		if m.Out1000MS != nil {
			v := p.Observe1000.Milliseconds() - *m.Out1000MS
			if remaining == nil || v < *remaining {
				remaining = &v
			}
		}
		out.RemainingObservationMS = remaining
		out.Allowed = remaining != nil && *remaining > 0
	}
	out.Reason = m.Activity
	return out, nil
}

// AuthorizationAt is a read-only query; it cannot schedule or transmit a
// request. The gate recomputes the decision inside its reservation transaction.
func (s *Store) Authorization(ctx context.Context, source, id, capability string) (Authorization, error) {
	var out Authorization
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		var err error
		out, err = authorization(ctx, c, source, id, capability, s.clock.Now().UnixMilli(), s.policy)
		return err
	})
	return out, err
}

func zeroMS() *int64 {
	n := int64(0)
	return &n
}

func nextMembership(rank *int) string {
	if rank == nil {
		return "outside"
	}
	if *rank <= Deep {
		return "core"
	}
	return "inside"
}

// transition never invents exit or return dates for seed-only identities.
// Only consecutive comparable valid observations contribute elapsed time.
func transition(m Member, rank *int, elapsed int64, p Policy) (Member, []string) {
	before := m
	m.Rank = rank
	m.Membership = nextMembership(rank)
	var events []string
	if m.Qualification != "historical_verified" {
		return m, events
	}
	if before.Membership != "unknown" {
		if before.Membership != "core" && m.Membership == "core" {
			events = append(events, "enter_top100")
		}
		if before.Membership == "core" && m.Membership != "core" {
			events = append(events, "exit_top100")
		}
		if before.Membership == "outside" && m.Membership != "outside" {
			events = append(events, "return_top1000")
			m.BackfillPending = true
		}
		if before.Membership != "outside" && m.Membership == "outside" {
			events = append(events, "exit_top1000")
		}
	}
	switch m.Membership {
	case "core":
		if before.Activity != "core" && before.Membership != "unknown" {
			m.BackfillPending = true
		}
		m.Activity, m.Out100MS, m.Out1000MS = "core", nil, nil
	case "inside":
		switch before.Membership {
		case "core", "outside":
			m.Activity, m.Out100MS, m.Out1000MS = "observe100", zeroMS(), nil
		case "inside":
			if m.Out100MS != nil {
				n := min(p.Observe100.Milliseconds(), *m.Out100MS+elapsed)
				m.Out100MS = &n
			}
		}
	case "outside":
		switch before.Membership {
		case "core", "inside":
			m.Out1000MS = zeroMS()
			if before.Activity != "archived" {
				m.Activity = "observe1000"
			}
		case "outside":
			if m.Out1000MS != nil {
				n := min(p.Observe1000.Milliseconds(), *m.Out1000MS+elapsed)
				m.Out1000MS = &n
			}
			if m.Out100MS != nil {
				n := min(p.Observe100.Milliseconds(), *m.Out100MS+elapsed)
				m.Out100MS = &n
			}
		}
	}
	if (m.Out100MS != nil && *m.Out100MS >= p.Observe100.Milliseconds()) ||
		(m.Out1000MS != nil && *m.Out1000MS >= p.Observe1000.Milliseconds()) {
		m.Activity = "archived"
	}
	if m.Activity == "archived" && before.Activity != "archived" {
		events = append(events, "archive")
	}
	return m, events
}

// applyPublication is called only after proving all ranking pages. Member
// changes, events and the pointer are committed together. Replaying a complete
// job cannot create additional events.
func (s *Store) applyPublication(ctx context.Context, tx *sql.Tx, job string, now int64, ranks map[string]int) error {
	if len(ranks) != Top {
		return fmt.Errorf("incomplete rank set")
	}
	var previous *int64
	var healthy bool
	if err := tx.QueryRowContext(ctx, "SELECT published_ms,healthy FROM m01_source_status WHERE source=?", Binance).Scan(&previous, &healthy); err != nil {
		return err
	}
	if previous != nil && now < *previous {
		return fmt.Errorf("ranking time moved backwards")
	}
	var elapsed int64
	if healthy && fresh(previous, now, s.policy) {
		elapsed = now - *previous
	}
	rows, err := tx.QueryContext(ctx, memberSelect+` WHERE source=? AND
(source_id IN (SELECT source_id FROM m01_rank_item WHERE job_id=?) OR
 (qualification='historical_verified' AND NOT(activity='archived' AND membership='outside'))) LIMIT 100001`, Binance, job)
	if err != nil {
		return err
	}
	known := make(map[string]Member)
	for rows.Next() {
		m, err := scanMember(rows)
		if err != nil {
			rows.Close()
			return err
		}
		known[m.ID] = m
		if len(known) > 100000 {
			rows.Close()
			return fmt.Errorf("lifecycle transaction exceeds bounded member limit")
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for id := range ranks {
		if _, ok := known[id]; !ok {
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_member(source,source_id,stable_id,qualification,proof_ref) VALUES(?,?,?,'not_confirmed','')", Binance, id, stableID(Binance, id)); err != nil {
				return err
			}
			known[id] = Member{Source: Binance, ID: id, Qualification: "not_confirmed", Membership: "unknown", Activity: "unknown"}
		}
	}
	for id, before := range known {
		n, exists := ranks[id]
		if !exists && before.Qualification != "historical_verified" {
			// Ordinary identities retain historical evidence, but absence is
			// not a lifecycle event and cannot trigger deep discovery.
			continue
		}
		var rank *int
		if exists {
			rank = &n
		}
		m := before
		newQualification := exists && n <= Deep && before.Qualification != "historical_verified"
		if newQualification {
			m.Qualification = "historical_verified"
			m.ProofRef = job + ":" + id
			m.QualifiedAtMS = &now
		}
		m, events := transition(m, rank, elapsed, s.policy)
		if newQualification {
			events = append(events, "historical_qualified")
		}
		if _, err := tx.ExecContext(ctx, `UPDATE m01_member SET qualification=?,proof_ref=?,qualified_at_ms=?,
membership=?,rank_number=?,activity=?,out100_ms=?,out1000_ms=?,last_batch=?,backfill_pending=?
WHERE source=? AND source_id=?`, m.Qualification, m.ProofRef, m.QualifiedAtMS, m.Membership, m.Rank, m.Activity, m.Out100MS, m.Out1000MS, job, m.BackfillPending, Binance, id); err != nil {
			return err
		}
		for _, kind := range events {
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_lifecycle_event VALUES(?,?,?,?,?,?,?)", job, Binance, id, kind, now, before.Activity, m.Activity); err != nil {
				return err
			}
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE m01_source_status SET publication=?,published_ms=?,healthy=1 WHERE source=?", job, now, Binance)
	return err
}
