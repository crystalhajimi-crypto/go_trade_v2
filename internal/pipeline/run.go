package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"time"
)

const ddl = `
CREATE TABLE manifest(id INTEGER PRIMARY KEY CHECK(id=1), version TEXT NOT NULL, publication TEXT NOT NULL, inputs BLOB NOT NULL, digest TEXT NOT NULL, published_at TEXT NOT NULL, mode TEXT NOT NULL CHECK(mode='retrospective'));
CREATE TABLE identity(origin TEXT NOT NULL, source TEXT NOT NULL, source_id TEXT NOT NULL, stable_id TEXT NOT NULL, qualification TEXT NOT NULL, proof_ref TEXT NOT NULL, qualified_ms INTEGER, PRIMARY KEY(origin,source,source_id));
CREATE TABLE record(id TEXT PRIMARY KEY, source TEXT NOT NULL, source_id TEXT NOT NULL, kind TEXT NOT NULL, content_hash TEXT NOT NULL, normalized BLOB NOT NULL, UNIQUE(source,source_id,kind,content_hash));
CREATE TABLE evidence(origin TEXT NOT NULL, pointer TEXT NOT NULL, path TEXT NOT NULL, source TEXT NOT NULL, source_id TEXT NOT NULL, kind TEXT NOT NULL, logical_key TEXT NOT NULL, raw_hash TEXT NOT NULL, observed TEXT, status TEXT NOT NULL, record_id TEXT REFERENCES record(id), PRIMARY KEY(origin,pointer,path));
CREATE INDEX evidence_record ON evidence(record_id);
CREATE TABLE ranking_publication(id TEXT PRIMARY KEY, observed_ms INTEGER NOT NULL, scope TEXT NOT NULL);
CREATE TABLE ranking_entry(publication TEXT NOT NULL REFERENCES ranking_publication(id), rank INTEGER NOT NULL, source_id TEXT NOT NULL, record_id TEXT NOT NULL REFERENCES record(id), PRIMARY KEY(publication,rank), UNIQUE(publication,source_id));
CREATE TABLE ranking_event(prior TEXT NOT NULL REFERENCES ranking_publication(id), current TEXT NOT NULL REFERENCES ranking_publication(id), source_id TEXT NOT NULL, kind TEXT NOT NULL, prior_rank INTEGER, current_rank INTEGER, from_ms INTEGER NOT NULL, to_ms INTEGER NOT NULL, gap INTEGER NOT NULL, PRIMARY KEY(prior,current,source_id,kind));
CREATE TABLE coverage(source TEXT NOT NULL, subject TEXT NOT NULL, dataset TEXT NOT NULL, ref TEXT NOT NULL, kind TEXT NOT NULL, from_ms INTEGER, through_ms INTEGER, quality TEXT NOT NULL, PRIMARY KEY(source,subject,dataset,ref,kind));
CREATE TABLE input_count(origin TEXT NOT NULL, category TEXT NOT NULL, key TEXT NOT NULL, n INTEGER NOT NULL CHECK(n>=0), PRIMARY KEY(origin,category,key));
CREATE VIEW source_record_versions AS SELECT source,source_id,kind,logical_key,count(DISTINCT record_id) AS versions FROM evidence WHERE status='mapped' GROUP BY source,source_id,kind,logical_key;
CREATE VIEW standard_order AS SELECT * FROM record WHERE kind='order';
CREATE VIEW trade_behavior AS SELECT id,source,source_id,kind,json_extract(CAST(normalized AS TEXT),'$.behavior') AS behavior FROM record WHERE kind IN ('order','event');
CREATE VIEW position_report AS SELECT * FROM record WHERE kind IN ('position','history');
CREATE VIEW position_lifecycle_candidate AS SELECT * FROM trade_behavior WHERE json_extract(behavior,'$.quality')='known';
CREATE VIEW account_observation AS SELECT * FROM record WHERE kind IN ('detail','trader');
CREATE VIEW copier_observation AS SELECT * FROM record WHERE kind='copier';
CREATE VIEW best_runtime_rank AS SELECT source_id,min(rank) AS best_rank,min(p.observed_ms) AS first_observed_ms FROM ranking_entry e JOIN ranking_publication p ON p.id=e.publication GROUP BY source_id;
`

type Options struct {
	Archive      string
	Runtime      string
	Output       string
	Progress     io.Writer
	Resume       bool
	ExistingOnly bool // Accept must not start either build during report recovery.
	Base         string
	hook         func(cursor) error
	batch        int64
}

type Report struct {
	Version     string           `json:"version"`
	Publication string           `json:"publication"`
	Mode        string           `json:"mode"`
	Inputs      []Input          `json:"inputs"`
	Digest      string           `json:"digest"`
	Counts      map[string]int64 `json:"counts"`
	Coverage    map[string]int64 `json:"coverage"`
	Quality     map[string]int64 `json:"quality"`
	PublishedAt string           `json:"published_at"`
	// Complete means local publication/reconciliation completed, NOT upstream
	// coverage or acceptance. Every publication is retrospective.
	Complete        bool `json:"complete"`
	RebuildVerified bool `json:"rebuild_verified"`
	RealAcceptance  bool `json:"real_acceptance"`
}

type writer struct {
	prior       bool
	reused      int64
	issueCounts map[[2]string]int64
	ctx         context.Context
	tx          *sql.Tx
	progress    io.Writer
	count       int64
	cursor
	db             *sql.DB
	pub, label     string
	started        time.Time
	initial, batch int64
	hook           func(cursor) error
}

func (w *writer) exec(q string, args ...any) error {
	_, err := w.tx.ExecContext(w.ctx, q, args...)
	return err
}
func (w *writer) tally(origin, category, k string, n int64) error {
	if category == "field_issue_observation" {
		if w.issueCounts == nil {
			w.issueCounts = make(map[[2]string]int64)
		}
		w.issueCounts[[2]string{origin, k}] += n
		return nil
	}
	return w.exec("INSERT INTO input_count VALUES(?,?,?,?) ON CONFLICT(origin,category,key) DO UPDATE SET n=n+excluded.n", origin, category, k, n)
}
func stageLog(out io.Writer, name string) {
	if out != nil {
		now := time.Now().UTC()
		fmt.Fprintf(out, "m03 UTC=%s Beijing=%s stage=%s\n", now.Format(time.RFC3339), now.In(time.FixedZone("CST", 8*3600)).Format(time.RFC3339), name)
	}
}
func (w *writer) beat() {
	w.count++
	if w.progress != nil && w.count%10000 == 0 {
		fmt.Fprintf(w.progress, "m03 processed evidence links: %d\n", w.count)
	}
}
func (w *writer) put(origin, pointer, path, source, id, kind, logical, rawHash string, observed *string, m map[string]any, approved bool) (string, error) {
	w.beat()
	status := "mapped"
	var recID any
	r, err := normalize(source, id, kind, m)
	switch {
	case kindAlias(source, kind) == "":
		status = "unsupported_dataset"
	case err != nil:
		status = "invalid_source_record"
	case !approved && r.Kind != "ranking":
		status = "unverified_historical_qualification"
	default:
		if e := checkSource(r, m); e != nil {
			return "", e
		}
		b, e := json.Marshal(r)
		if e != nil {
			return "", e
		}
		if e = w.exec("INSERT INTO record VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING", r.ID, source, id, r.Kind, r.ContentHash, b); e != nil {
			return "", e
		}
		// All links to identical canonical content are retained. This does not
		// assert that source-identical aggregate order observations are fills.
		recID = r.ID
		for _, issue := range r.Issues {
			if e = w.tally(origin, "field_issue_observation", issue, 1); e != nil {
				return "", e
			}
		}
	}
	if err = w.exec("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?,?,?,?)", origin, pointer, path, source, id, kind, logical, rawHash, observed, status, recID); err != nil {
		return "", err
	}
	if status != "mapped" {
		return "", nil
	}
	return r.ID, nil
}

func (w *writer) qualified(origin, source, id string) (bool, error) {
	var yes bool
	err := w.tx.QueryRowContext(w.ctx, "SELECT EXISTS(SELECT 1 FROM identity WHERE origin=? AND source=? AND source_id=? AND qualification='historical_verified')", origin, source, id).Scan(&yes)
	return yes, err
}

// Build commits private batches before atomic publication. A failed/interrupted
// build never changes an existing publication. Input snapshots are not opened
// for writing, and no M01/M02 process or schema is touched.
func Build(ctx context.Context, opt Options) (Report, error) {
	var report Report
	if opt.Output == "" || (opt.Archive == "" && opt.Runtime == "") {
		return report, fmt.Errorf("at least one snapshot and a new output required")
	}
	if _, err := os.Lstat(opt.Output); err == nil || !os.IsNotExist(err) {
		return report, fmt.Errorf("output already exists or inaccessible")
	}
	var archive, run *snapshot
	var err error
	if opt.Archive != "" {
		stageLog(opt.Progress, "archive fingerprint and integrity")
		archive, err = openSnapshot(ctx, opt.Archive, "archive")
		if err != nil {
			return report, err
		}
		defer archive.db.Close()
	}
	if opt.Runtime != "" {
		run, err = openSnapshot(ctx, opt.Runtime, "runtime")
		if err != nil {
			return report, err
		}
		defer run.db.Close()
	}
	if archive != nil && run != nil && (archive.Lineage != run.Lineage || archive.ImportID != run.ImportID || archive.SHA256 != run.seedHash) {
		return report, fmt.Errorf("archive/runtime seed lineage or SHA mismatch")
	}
	for _, s := range []*snapshot{archive, run} {
		if s != nil {
			report.Inputs = append(report.Inputs, s.Input)
		}
	}
	report.Version, report.Mode = Version, "retrospective"
	in, err := json.Marshal(report.Inputs)
	if err != nil {
		return report, err
	}
	report.Publication = key(Version, string(in))
	dest, err := filepath.Abs(opt.Output)
	if err != nil {
		return report, err
	}
	stage, err := stageFile(dest, opt.Resume)
	if err != nil {
		return report, err
	}
	defer func() {
		if !opt.Resume || report.Complete {
			for _, suffix := range []string{"", "-journal", "-wal", "-shm"} {
				os.Remove(stage + suffix)
			}
		}
	}()
	db, err := sql.Open("sqlite", uri(stage, "mode=rw&_txlock=immediate&_pragma=foreign_keys(1)&_pragma=journal_mode(DELETE)&_pragma=synchronous(FULL)&_pragma=temp_store(FILE)"))
	if err != nil {
		return report, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return report, err
	}
	w := writer{ctx: ctx, db: db, tx: tx, pub: report.Publication, progress: opt.Progress, batch: opt.batch, hook: opt.hook}
	if w.batch <= 0 {
		w.batch = 5000
	}
	defer func() { w.tx.Rollback() }()
	if err = w.initialize(archive, run, opt.Base); err != nil {
		return report, err
	}
	if w.phase == "sealed" {
		w.tx.Rollback()
		if err = db.Close(); err != nil {
			return report, err
		}
		r, e := Inspect(ctx, stage)
		if e != nil {
			return report, e
		}
		if r.Publication != report.Publication {
			return report, fmt.Errorf("sealed publication mismatch")
		}
		if e = os.Link(stage, dest); e != nil {
			return report, e
		}
		report = r
		return report, nil
	}
	if err = w.process(archive, run); err != nil {
		return report, err
	}
	tx = w.tx
	for _, s := range []*snapshot{archive, run} {
		if s != nil {
			stageLog(opt.Progress, "verify input unchanged")
			if err = s.unchanged(ctx); err != nil {
				return report, err
			}
		}
	}
	stageLog(opt.Progress, "business digest")
	report.Digest, err = resultDigest(ctx, tx)
	if err != nil {
		return report, err
	}
	report.PublishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	if err = w.exec("INSERT INTO manifest VALUES(1,?,?,?,?,?,?)", Version, report.Publication, in, report.Digest, report.PublishedAt, report.Mode); err != nil {
		return report, err
	}
	if err = w.exec("UPDATE checkpoint SET phase='sealed' WHERE id=1"); err != nil {
		return report, err
	}
	stageLog(opt.Progress, "commit staging")
	if err = tx.Commit(); err != nil {
		return report, err
	}
	if err = checkDB(ctx, db); err != nil {
		return report, err
	}
	stageLog(opt.Progress, "report and quality counts")
	if err = readReport(ctx, db, &report); err != nil {
		return report, err
	}
	if err = db.Close(); err != nil {
		return report, err
	}
	if err = ctx.Err(); err != nil {
		return report, err
	}
	if err = os.Link(stage, dest); err != nil {
		return report, fmt.Errorf("publish without overwrite: %w", err)
	}
	report.Complete = true
	return report, nil
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func hashRow(h hash.Hash, row []any) error {
	b, err := json.Marshal(row)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(h, "%d:", len(b))
	if err != nil {
		return err
	}
	_, err = h.Write(b)
	return err
}

// Include every business row and evidence mapping in deterministic order.
func resultDigest(ctx context.Context, q queryer) (string, error) {
	return digestQueries(ctx, q, []string{
		"SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name",
		"SELECT * FROM movement ORDER BY record_id",
		"SELECT * FROM balance_fact ORDER BY record_id,field",
		"SELECT * FROM identity ORDER BY origin,source,source_id",
		"SELECT * FROM record ORDER BY id",
		"SELECT * FROM evidence ORDER BY origin,pointer,path",
		"SELECT * FROM ranking_publication ORDER BY id",
		"SELECT * FROM ranking_entry ORDER BY publication,rank",
		"SELECT * FROM ranking_event ORDER BY prior,current,source_id,kind",
		"SELECT * FROM coverage ORDER BY source,subject,dataset,ref,kind",
		"SELECT * FROM input_count ORDER BY origin,category,key",
	})
}

func readReport(ctx context.Context, db *sql.DB, report *Report) error {
	report.Counts, report.Coverage, report.Quality = map[string]int64{}, map[string]int64{}, map[string]int64{}
	for _, t := range []string{"movement", "balance_fact", "identity", "record", "evidence", "ranking_publication", "ranking_entry", "ranking_event", "coverage", "source_record_versions", "standard_order", "position_report", "position_lifecycle_candidate", "account_observation", "copier_observation"} {
		var n int64
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+t).Scan(&n); err != nil {
			return err
		}
		report.Counts[t] = n
	}
	for _, a := range []struct {
		q    string
		dest map[string]int64
	}{
		{"SELECT kind,count(*) FROM record GROUP BY kind", report.Counts},
		{"SELECT 'logical_keys_with_multiple_versions',count(*) FROM source_record_versions WHERE versions>1", report.Quality},
		{"SELECT 'deduplicated_mapped_observations',count(*)-(SELECT count(*) FROM record) FROM evidence WHERE status='mapped'", report.Quality},
		{"SELECT status,count(*) FROM evidence GROUP BY status", report.Quality},
		{"SELECT 'movement:'||CASE WHEN reason='' THEN 'anchored' ELSE reason END,count(*) FROM movement GROUP BY reason", report.Quality},
		{"SELECT 'money:'||field||':'||quality||':'||coalesce(unit,'unit_unknown'),count(*) FROM balance_fact GROUP BY field,quality,unit", report.Quality},
		{"SELECT 'position:'||link_status,count(*) FROM position_chain GROUP BY link_status", report.Quality},
		{"SELECT 'unknown_available_at',count(*) FROM movement", report.Quality},
		{"SELECT kind||':'||quality,count(*) FROM coverage GROUP BY kind,quality", report.Coverage},
		{"SELECT origin||':'||category||':'||key,n FROM input_count ORDER BY 1", report.Quality},
	} {
		rows, err := db.QueryContext(ctx, a.q)
		if err != nil {
			return err
		}
		for rows.Next() {
			var k string
			var n int64
			if err = rows.Scan(&k, &n); err != nil {
				rows.Close()
				return err
			}
			a.dest[k] = n
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

// Inspect detects changed result rows; it does not rerun source normalization.
func Inspect(ctx context.Context, path string) (Report, error) {
	var r Report
	p, err := staticFile(path)
	if err != nil {
		return r, err
	}
	db, err := sql.Open("sqlite", uri(p, "mode=ro&immutable=1&_pragma=query_only(1)"))
	if err != nil {
		return r, err
	}
	defer db.Close()
	return inspectDB(ctx, db)
}
func inspectDB(ctx context.Context, db *sql.DB) (Report, error) {
	var r Report
	var err error
	db.SetMaxOpenConns(1)
	if err = checkDB(ctx, db); err != nil {
		return r, err
	}
	var in []byte
	if err = db.QueryRowContext(ctx, "SELECT version,publication,inputs,digest,published_at,mode FROM manifest WHERE id=1").Scan(&r.Version, &r.Publication, &in, &r.Digest, &r.PublishedAt, &r.Mode); err != nil {
		return r, err
	}
	if r.Version != Version || r.Mode != "retrospective" || r.Publication != key(Version, string(in)) {
		return r, fmt.Errorf("incompatible or changed publication manifest")
	}
	if err = json.Unmarshal(in, &r.Inputs); err != nil {
		return r, err
	}
	d, err := resultDigest(ctx, db)
	if err != nil {
		return r, err
	}
	if d != r.Digest {
		return r, fmt.Errorf("publication content digest mismatch")
	}
	if err = readReport(ctx, db, &r); err != nil {
		return r, err
	}
	r.Complete = true
	return r, nil
}

// Audit rebuilds in an independent temporary workspace from identical pinned
// inputs and compares the canonical digest, not SQLite physical file bytes.
func Audit(ctx context.Context, opt Options) (Report, error) {
	var r Report
	stageLog(opt.Progress, "inspect before rebuild")
	actual, err := Inspect(ctx, opt.Output)
	if err != nil {
		return r, err
	}
	if opt.Resume {
		return rebuild(ctx, opt, actual)
	}
	opt.Base = ""
	dir, err := os.MkdirTemp(filepath.Dir(opt.Output), ".m03-audit-")
	if err != nil {
		return r, err
	}
	defer os.RemoveAll(dir)
	opt.Output = filepath.Join(dir, "rebuild.db")
	expected, err := Build(ctx, opt)
	if err != nil {
		return r, err
	}
	if expected.Publication != actual.Publication || expected.Digest != actual.Digest {
		return r, fmt.Errorf("independent rebuild mismatch")
	}
	actual.RebuildVerified = true
	return actual, nil
}
