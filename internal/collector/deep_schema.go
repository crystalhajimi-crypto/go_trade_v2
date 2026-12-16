package collector

import (
	"context"
	"database/sql"
	"fmt"
)

// Private runtime migration 2. Preserve the exact v1 DDL and seed/instance,
// old rank job IDs, debit history, owner marker, seals and public schema 1.
// Old binaries reject version 2; stop *all* writers before upgrading.
const deepDDL = `
CREATE TABLE m01_deep_job(
 id TEXT PRIMARY KEY, source TEXT NOT NULL, source_id TEXT NOT NULL,
 endpoint TEXT NOT NULL, mode TEXT NOT NULL CHECK(mode IN ('refresh','incremental','backfill')),
 state TEXT NOT NULL CHECK(state IN ('pending','running','paused','failed','complete','partial')),
 created_ms INTEGER NOT NULL, due_ms INTEGER NOT NULL,
 priority INTEGER NOT NULL CHECK(priority BETWEEN 1 AND 3),
 window_start_ms INTEGER, window_end_ms INTEGER,
 page INTEGER NOT NULL DEFAULT 1, cursor TEXT NOT NULL DEFAULT '',
 first_total INTEGER, row_count INTEGER NOT NULL DEFAULT 0,
 used INTEGER NOT NULL DEFAULT 0, budget INTEGER NOT NULL CHECK(budget BETWEEN 1 AND 100),
 owner TEXT, generation INTEGER NOT NULL DEFAULT 0, lease_until_ms INTEGER,
 stop_requested INTEGER NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT '',
 finished_ms INTEGER
);
CREATE UNIQUE INDEX m01_deep_active ON m01_deep_job(source,source_id,endpoint)
 WHERE state IN ('pending','running','paused');
CREATE INDEX m01_deep_due ON m01_deep_job(source,state,due_ms,priority,created_ms);
CREATE TABLE m01_deep_attempt(
 request_id TEXT PRIMARY KEY REFERENCES m01_request(id),
 job_id TEXT NOT NULL REFERENCES m01_deep_job(id),
 generation INTEGER NOT NULL, page INTEGER NOT NULL, cursor TEXT NOT NULL
);
CREATE INDEX m01_deep_attempt_job ON m01_deep_attempt(job_id);
CREATE TABLE m01_deep_page(
 job_id TEXT NOT NULL REFERENCES m01_deep_job(id), page INTEGER NOT NULL,
 request_id TEXT NOT NULL UNIQUE REFERENCES m01_deep_attempt(request_id),
 total INTEGER, count INTEGER NOT NULL, cursor TEXT NOT NULL, observed_ms INTEGER NOT NULL, boundary_risk INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(job_id,page)
);
CREATE TABLE m01_deep_revision(
 source TEXT NOT NULL, source_id TEXT NOT NULL, kind TEXT NOT NULL,
 record_key TEXT NOT NULL, content_hash TEXT NOT NULL, first_request TEXT NOT NULL REFERENCES m01_request(id),
 first_path TEXT NOT NULL, source_time TEXT, first_observed_ms INTEGER NOT NULL,
 PRIMARY KEY(source,source_id,kind,record_key,content_hash),
 FOREIGN KEY(source,source_id) REFERENCES m01_member(source,source_id)
);
CREATE TABLE m01_deep_observation(
 request_id TEXT NOT NULL REFERENCES m01_request(id), path TEXT NOT NULL,
 source TEXT NOT NULL, source_id TEXT NOT NULL, kind TEXT NOT NULL, record_key TEXT NOT NULL,
 content_hash TEXT NOT NULL, observed_ms INTEGER NOT NULL,
 PRIMARY KEY(request_id,path),
 FOREIGN KEY(source,source_id,kind,record_key,content_hash)
 REFERENCES m01_deep_revision(source,source_id,kind,record_key,content_hash)
);
CREATE INDEX m01_deep_observation_key ON m01_deep_observation(source,source_id,kind,record_key);
CREATE TABLE m01_deep_watermark(
 source TEXT NOT NULL, source_id TEXT NOT NULL, endpoint TEXT NOT NULL,
 covered_from_ms INTEGER, covered_through_ms INTEGER, last_complete_ms INTEGER NOT NULL,
 job_id TEXT NOT NULL REFERENCES m01_deep_job(id),
 PRIMARY KEY(source,source_id,endpoint)
);
CREATE TABLE m01_deep_gap(
 job_id TEXT PRIMARY KEY REFERENCES m01_deep_job(id), reason TEXT NOT NULL,
 window_start_ms INTEGER, window_end_ms INTEGER, recorded_ms INTEGER NOT NULL, resolved_by TEXT REFERENCES m01_deep_job(id)
);
CREATE TABLE m01_radar_status(
 id INTEGER PRIMARY KEY CHECK(id=1), request_id TEXT REFERENCES m01_request(id),
 observed_ms INTEGER, healthy INTEGER NOT NULL DEFAULT 0
);
INSERT INTO m01_radar_status(id) VALUES(1);
CREATE TABLE m01_radar_activity(
 source_id TEXT PRIMARY KEY, present INTEGER NOT NULL CHECK(present IN (0,1)),
 request_id TEXT NOT NULL REFERENCES m01_request(id), observed_ms INTEGER NOT NULL
);
CREATE TABLE m01_radar_event(
 request_id TEXT NOT NULL REFERENCES m01_request(id), source_id TEXT NOT NULL,
 kind TEXT NOT NULL, observed_ms INTEGER NOT NULL,
 PRIMARY KEY(request_id,source_id,kind)
);
`

func runtimeV2Hash() string { return digest([]byte(runtimeDDL + deepDDL)) }

func (s *Store) upgradeDeep(ctx context.Context) error {
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		var version int
		var hash string
		if err := tx.QueryRowContext(ctx, "SELECT version,ddl_hash FROM m01_runtime_meta WHERE id=1").Scan(&version, &hash); err != nil {
			return err
		}
		if version == 2 && hash == runtimeV2Hash() {
			return nil
		}
		if version != 1 || hash != digest([]byte(runtimeDDL)) {
			return fmt.Errorf("unsupported M01 runtime format")
		}
		var running int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM m01_rank_job WHERE state='running'").Scan(&running); err != nil {
			return err
		}
		if running != 0 {
			return fmt.Errorf("%w: stop and recover running V1 ranking with the V1 binary before upgrade", ErrBlocked)
		}
		if _, err := tx.ExecContext(ctx, deepDDL); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "UPDATE m01_runtime_meta SET version=2,ddl_hash=? WHERE id=1", runtimeV2Hash())
		return err
	})
}
