package collector

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/legacy"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

const (
	Binance  = "binance_copy"
	Radar    = "911quant"
	Ranking  = "ranking"
	Top      = 1000
	Deep     = 100
	PageSize = 30
	Pages    = (Top + PageSize - 1) / PageSize
)

var (
	ErrBlocked  = errors.New("collection blocked")
	ErrConflict = errors.New("collection conflict")
	ErrLease    = errors.New("collection lease expired or superseded")
)

// The runtime is deliberately a new standalone M01 database. No changes are
// made to public migration 1, the compact offline archive, or other modules.
const runtimeDDL = `
CREATE TABLE m01_runtime_meta(
 id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL,
 ddl_hash TEXT NOT NULL, instance TEXT NOT NULL UNIQUE, seed_hash TEXT NOT NULL,
 seed_import TEXT NOT NULL, lineage TEXT NOT NULL, policy BLOB NOT NULL
);
CREATE TABLE m01_member(
 source TEXT NOT NULL, source_id TEXT NOT NULL, stable_id TEXT NOT NULL UNIQUE,
 qualification TEXT NOT NULL CHECK(qualification IN ('historical_verified','pending_review','not_confirmed')),
 proof_ref TEXT NOT NULL, qualified_at_ms INTEGER, seed_proof BLOB,
 membership TEXT NOT NULL DEFAULT 'unknown' CHECK(membership IN ('unknown','core','inside','outside')),
 rank_number INTEGER, activity TEXT NOT NULL DEFAULT 'unknown'
   CHECK(activity IN ('unknown','core','observe100','observe1000','archived')),
 out100_ms INTEGER, out1000_ms INTEGER, last_batch TEXT,
 backfill_pending INTEGER NOT NULL DEFAULT 0 CHECK(backfill_pending IN (0,1)),
 PRIMARY KEY(source,source_id)
);
CREATE TABLE m01_rank_job(
 id TEXT PRIMARY KEY, state TEXT NOT NULL CHECK(state IN ('pending','running','paused','failed','complete')),
 created_ms INTEGER NOT NULL, next_page INTEGER NOT NULL DEFAULT 1,
 first_total INTEGER, owner TEXT, generation INTEGER NOT NULL DEFAULT 0,
 lease_until_ms INTEGER, stop_requested INTEGER NOT NULL DEFAULT 0,
 used INTEGER NOT NULL DEFAULT 0, budget INTEGER NOT NULL,
 reason TEXT NOT NULL DEFAULT ''
);
CREATE TABLE m01_rank_schedule(
 id INTEGER PRIMARY KEY CHECK(id=1), interval_ms INTEGER NOT NULL,
 next_due_ms INTEGER NOT NULL, active_job TEXT REFERENCES m01_rank_job(id)
);
CREATE TABLE m01_source_status(
 source TEXT PRIMARY KEY, publication TEXT REFERENCES m01_rank_job(id),
 published_ms INTEGER, healthy INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE m01_guard(
 source TEXT PRIMARY KEY, root TEXT NOT NULL, state_hash TEXT NOT NULL, config_hash TEXT NOT NULL,
 legacy_state BLOB NOT NULL, legacy_config BLOB NOT NULL,
 min_interval_ms INTEGER NOT NULL, hourly_limit INTEGER NOT NULL, endpoint_limit INTEGER NOT NULL,
 ranking_reserve INTEGER NOT NULL, ready_ms INTEGER NOT NULL, last_clock_ms INTEGER NOT NULL,
 block_until_ms INTEGER NOT NULL, blocked INTEGER NOT NULL, failures INTEGER NOT NULL,
 seal TEXT NOT NULL
);
CREATE TABLE m01_request(
 id TEXT PRIMARY KEY, source TEXT NOT NULL, job_id TEXT REFERENCES m01_rank_job(id), generation INTEGER,
 endpoint TEXT NOT NULL, page INTEGER, at_ms INTEGER NOT NULL,
 request_json BLOB, outcome TEXT NOT NULL CHECK(outcome IN ('legacy','reserved','success','failed','unknown')),
 http_status INTEGER, response_hash TEXT REFERENCES m01_payload(hash), finished_ms INTEGER,
 reason TEXT NOT NULL DEFAULT ''
);
CREATE INDEX m01_request_window ON m01_request(source,at_ms);
CREATE UNIQUE INDEX m01_one_inflight ON m01_request(source) WHERE outcome='reserved';
CREATE TABLE m01_payload(hash TEXT PRIMARY KEY, raw BLOB NOT NULL);
CREATE TABLE m01_rank_page(
 job_id TEXT NOT NULL REFERENCES m01_rank_job(id), page INTEGER NOT NULL,
 request_id TEXT NOT NULL UNIQUE REFERENCES m01_request(id), total INTEGER NOT NULL,
 length INTEGER NOT NULL, observed_ms INTEGER NOT NULL,
 PRIMARY KEY(job_id,page)
);
CREATE TABLE m01_rank_item(
 job_id TEXT NOT NULL, rank_number INTEGER NOT NULL, source_id TEXT NOT NULL,
 page INTEGER NOT NULL, page_index INTEGER NOT NULL, pnl TEXT NOT NULL,
 PRIMARY KEY(job_id,rank_number), UNIQUE(job_id,source_id),
 FOREIGN KEY(job_id,page) REFERENCES m01_rank_page(job_id,page)
);
CREATE TABLE m01_lifecycle_event(
 batch TEXT NOT NULL REFERENCES m01_rank_job(id), source TEXT NOT NULL, source_id TEXT NOT NULL,
 kind TEXT NOT NULL, at_ms INTEGER NOT NULL, before_state TEXT NOT NULL, after_state TEXT NOT NULL,
 PRIMARY KEY(batch,source,source_id,kind),
 FOREIGN KEY(source,source_id) REFERENCES m01_member(source,source_id)
);
CREATE INDEX m01_event_time ON m01_lifecycle_event(at_ms,batch);
INSERT INTO m01_source_status(source) VALUES('binance_copy'),('911quant');
`

// Policy uses only elapsed intervals bounded by consecutive valid publications.
// Duration and freshness defaults are deliberately conservative, configurable at
// creation, and persisted to prevent silent policy changes at restart.
type Policy struct {
	Observe100  time.Duration
	Observe1000 time.Duration
	MaxGap      time.Duration
	MaxBatchAge time.Duration
}

func DefaultPolicy() Policy {
	return Policy{Observe100: 30 * 24 * time.Hour, Observe1000: 14 * 24 * time.Hour, MaxGap: 48 * time.Hour, MaxBatchAge: 30 * time.Minute}
}

func (p Policy) validate() error {
	if p.Observe100 < time.Hour || p.Observe100 > 365*24*time.Hour ||
		p.Observe1000 < time.Hour || p.Observe1000 > 365*24*time.Hour ||
		p.MaxGap < time.Minute || p.MaxGap > 7*24*time.Hour ||
		p.MaxBatchAge < time.Minute || p.MaxBatchAge > time.Hour {
		return fmt.Errorf("invalid M01 policy")
	}
	return nil
}

type Store struct {
	db       *storage.DB
	clock    domain.Clock
	path     string
	instance string
	policy   Policy
}

func digest(raw []byte) string {
	h := sha256.Sum256(raw)
	return hex.EncodeToString(h[:])
}

func randomID() (string, error) {
	var b [24]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func stableID(source, id string) string {
	raw, _ := json.Marshal(struct{ Source, ID string }{source, id})
	return digest(raw)
}

func validID(s string) bool {
	return s != "" && len(s) <= 256 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n\t")
}

func Create(ctx context.Context, path, verifiedEvidencePath string, clock domain.Clock, policy Policy) (*Store, error) {
	seeds, err := legacy.ReadRuntimeSeeds(ctx, verifiedEvidencePath)
	if err != nil {
		return nil, err
	}
	return create(ctx, path, seeds, clock, policy)
}

func create(ctx context.Context, path string, seeds legacy.RuntimeSeeds, clock domain.Clock, policy Policy) (*Store, error) {
	if err := policy.validate(); err != nil {
		return nil, err
	}
	if clock == nil || seeds.SHA256 == "" || seeds.ImportID == "" || seeds.Lineage == "" {
		return nil, fmt.Errorf("invalid runtime seed or clock")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	instance, err := randomID()
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(policy)
	if err != nil {
		return nil, err
	}
	db, err := storage.Create(ctx, abs)
	if err != nil {
		return nil, err
	}
	err = db.Write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, runtimeDDL); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO m01_runtime_meta VALUES(1,1,?,?,?,?,?,?)", digest([]byte(runtimeDDL)), instance, seeds.SHA256, seeds.ImportID, seeds.Lineage, raw); err != nil {
			return err
		}
		for _, item := range seeds.Items {
			p := item.Proof
			if !validID(p.SourceID) || item.StableID != stableID(p.Source, p.SourceID) {
				return ErrConflict
			}
			var at *int64
			if p.State == "historical_verified" {
				if p.ObservedAt == nil || p.RawSHA256 == "" {
					return ErrConflict
				}
				t, err := time.Parse(time.RFC3339Nano, *p.ObservedAt)
				if err != nil || t.After(clock.Now()) {
					return fmt.Errorf("invalid historical proof time")
				}
				ms := t.UnixMilli()
				at = &ms
			}
			proof, err := json.Marshal(p)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO m01_member
(source,source_id,stable_id,qualification,proof_ref,qualified_at_ms,seed_proof)
VALUES(?,?,?,?,?,?,?)`, p.Source, p.SourceID, item.StableID, p.State, "legacy:"+seeds.ImportID+":"+digest(proof), at, proof); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	s := &Store{db: db, clock: clock, path: abs, instance: instance, policy: policy}
	if err := s.upgradeDeep(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func Open(ctx context.Context, path string, clock domain.Clock) (*Store, error) {
	if clock == nil {
		return nil, fmt.Errorf("clock required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	// Probe the private marker in read-only mode before opening storage for
	// writing. Passing the offline evidence DB cannot initialize or mutate it.
	file := filepath.ToSlash(abs)
	if runtime.GOOS == "windows" && !strings.HasPrefix(file, "/") {
		file = "/" + file
	}
	u := url.URL{Scheme: "file", Path: file, RawQuery: "mode=ro&_pragma=query_only(1)"}
	probe, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	var marker string
	probeErr := probe.QueryRowContext(ctx, "SELECT ddl_hash FROM m01_runtime_meta WHERE id=1").Scan(&marker)
	closeErr := probe.Close()
	if probeErr != nil || closeErr != nil || (marker != digest([]byte(runtimeDDL)) && marker != runtimeV2Hash()) {
		return nil, fmt.Errorf("not an M01 runtime database")
	}
	db, err := storage.Open(ctx, abs)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, clock: clock, path: abs}
	err = db.Query(ctx, func(c *sql.Conn) error {
		var version int
		var ddl string
		var raw []byte
		if err := c.QueryRowContext(ctx, "SELECT version,ddl_hash,instance,policy FROM m01_runtime_meta WHERE id=1").Scan(&version, &ddl, &s.instance, &raw); err != nil {
			return err
		}
		if !((version == 1 && ddl == digest([]byte(runtimeDDL))) || (version == 2 && ddl == runtimeV2Hash())) || !validID(s.instance) {
			return fmt.Errorf("unsupported M01 runtime format")
		}
		if err := json.Unmarshal(raw, &s.policy); err != nil {
			return err
		}
		return s.policy.validate()
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	if err := s.upgradeDeep(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

type Status struct {
	SeedHash            string
	Identities          int
	Qualifications      map[string]int
	EffectiveActivities map[string]int
	LatestPublication   *string
	PublishedAtMS       *int64
	RankingHealthy      bool
	HandoffReady        bool
	RequestsLastHour    int
	GuardBlockUntilMS   *int64
	GuardReadyAtMS      *int64
	GuardBlocked        bool
	GuardReason         string
	MinIntervalMS       *int64
	SourceHourlyLimit   *int
	RankingHourlyLimit  *int
	RankingReserve      *int
	RankingUsedLastHour int
	Jobs                []Job
	Schedule            *Schedule
	RuntimeVersion      int
	RadarActive         int
}

func (s *Store) Status(ctx context.Context) (Status, error) {
	out := Status{Qualifications: map[string]int{}, EffectiveActivities: map[string]int{}}
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		if err := c.QueryRowContext(ctx, "SELECT seed_hash,version FROM m01_runtime_meta").Scan(&out.SeedHash, &out.RuntimeVersion); err != nil {
			return err
		}
		var healthy bool
		if err := c.QueryRowContext(ctx, "SELECT publication,published_ms,healthy FROM m01_source_status WHERE source=?", Binance).Scan(&out.LatestPublication, &out.PublishedAtMS, &healthy); err != nil {
			return err
		}
		schedule, err := readSchedule(ctx, c)
		if err == nil {
			out.Schedule = &schedule
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		now := s.clock.Now().UnixMilli()
		out.RankingHealthy = healthy && fresh(out.PublishedAtMS, now, s.policy)
		rows, err := c.QueryContext(ctx, "SELECT source,qualification,activity,count(*) FROM m01_member GROUP BY source,qualification,activity")
		if err != nil {
			return err
		}
		for rows.Next() {
			var source, qualification, activity string
			var n int
			if err := rows.Scan(&source, &qualification, &activity, &n); err != nil {
				rows.Close()
				return err
			}
			out.Identities += n
			out.Qualifications[qualification] += n
			if source != Binance || !out.RankingHealthy {
				activity = "unknown"
			}
			out.EffectiveActivities[activity] += n
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		var radarHealthy bool
		var radarAt *int64
		if err := c.QueryRowContext(ctx, "SELECT healthy,observed_ms FROM m01_radar_status WHERE id=1").Scan(&radarHealthy, &radarAt); err != nil {
			return err
		}
		if radarHealthy && radarFresh(radarAt, now) {
			if err := c.QueryRowContext(ctx, `SELECT count(*) FROM m01_radar_activity a JOIN m01_radar_status s ON s.request_id=a.request_id JOIN m01_member m ON m.source='911quant' AND m.source_id=a.source_id WHERE a.present=1 AND m.qualification='historical_verified'`).Scan(&out.RadarActive); err != nil {
				return err
			}
			if out.RadarActive > 0 {
				out.EffectiveActivities["unknown"] -= out.RadarActive
				out.EffectiveActivities["core"] += out.RadarActive
			}
		}
		g, err := readGuard(ctx, c)
		if err == nil {
			out.GuardBlocked = g.blocked || now < g.blockUntil || now < g.ready || now < g.lastClock
			out.GuardBlockUntilMS = &g.blockUntil
			out.GuardReadyAtMS = &g.ready
			out.MinIntervalMS, out.SourceHourlyLimit, out.RankingHourlyLimit, out.RankingReserve = &g.interval, &g.limit, &g.endpointLimit, &g.rankingReserve
			switch {
			case g.blocked:
				out.GuardReason = "access_restriction"
			case now < g.lastClock:
				out.GuardReason = "clock_rollback"
			case now < g.ready:
				out.GuardReason = "handoff_cooldown"
			case now < g.blockUntil:
				out.GuardReason = "source_cooldown"
			default:
				if err := s.verifyHandoff(g); err != nil {
					out.GuardBlocked = true
					out.GuardReason = err.Error()
				} else {
					out.HandoffReady = true
				}
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		} else {
			out.GuardBlocked = true
			out.GuardReason = "old_guard_not_transferred"
		}
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_request WHERE source=? AND at_ms>?", Binance, now-hourMS).Scan(&out.RequestsLastHour); err != nil {
			return err
		}
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_request WHERE source=? AND at_ms>? AND endpoint IN ('legacy','ranking')", Binance, now-hourMS).Scan(&out.RankingUsedLastHour); err != nil {
			return err
		}
		jobs, err := c.QueryContext(ctx, jobSelect+" ORDER BY created_ms DESC,id LIMIT 20")
		if err != nil {
			return err
		}
		defer jobs.Close()
		for jobs.Next() {
			job, err := scanJob(jobs)
			if err != nil {
				return err
			}
			out.Jobs = append(out.Jobs, job)
		}
		return jobs.Err()
	})
	return out, err
}
