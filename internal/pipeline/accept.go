package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"
)

// Acceptance records the result of local checks separately from manual evidence
// review. No command closes issues or grants M01 acquisition permission.
type Acceptance struct {
	Report
	Blockers              []string         `json:"blockers"`
	ReceiptDigest         string           `json:"receipt_digest,omitempty"`
	FirstObserved         map[string]int64 `json:"runtime_first_observed_versions"`
	DecisionBlockers      []string         `json:"decision_blockers"`
	ReplayEvents          int              `json:"replay_events"`
	ReplayExcluded        map[string]int   `json:"replay_excluded,omitempty"`
	PrefixChecked         bool             `json:"prefix_checked"`
	DataEligibleForReview bool             `json:"data_eligible_for_review"`
	EligibleForReview     bool             `json:"eligible_for_review"`
	Samples               []Sample         `json:"samples"`
}
type Sample struct {
	Source, Kind, Origin, Pointer, Path, RecordID string
	Symbol, Side, PositionSide                    string
	Event, SourceTime, Open, Close                any
	FirstObservedUTC                              string
	Amounts                                       map[string]Value
}

func collect(ctx context.Context, path string, a *Acceptance) error {
	db, err := openResearch(ctx, path)
	if err != nil {
		return err
	}
	defer db.Close()
	// One deterministic sample per source/kind/origin, with exact evidence
	// pointer for manual comparisons. No raw payloads are written to stdout.
	rows, err := db.QueryContext(ctx, `WITH samples AS (SELECT e.origin,r.source,r.kind,min(r.id) rid FROM evidence e JOIN record r ON r.id=e.record_id GROUP BY e.origin,r.source,r.kind)
 SELECT s.source,s.kind,s.origin,e.pointer,e.path,r.id,r.normalized,coalesce(e.observed,'') FROM samples s JOIN record r ON r.id=s.rid
 JOIN evidence e ON e.rowid=(SELECT x.rowid FROM evidence x WHERE x.record_id=s.rid AND x.origin=s.origin ORDER BY x.observed IS NULL,rtrim(x.observed,'Z'),x.rowid LIMIT 1)
 ORDER BY s.source,s.kind,s.origin`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var s Sample
		var raw []byte
		if err = rows.Scan(&s.Source, &s.Kind, &s.Origin, &s.Pointer, &s.Path, &s.RecordID, &raw, &s.FirstObservedUTC); err != nil {
			return err
		}
		var r Record
		if err = json.Unmarshal(raw, &r); err != nil {
			return err
		}
		s.Symbol, s.Side, s.PositionSide = r.Symbol, r.ReportedSide, string(r.PositionSide)
		s.Event, s.SourceTime, s.Open, s.Close = r.EventTime, r.SourceTime, r.OpenTime, r.CloseTime
		s.Amounts = r.Amounts
		a.Samples = append(a.Samples, s)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	// Count distinct mapped runtime versions. The adapter verifies first_request,
	// first_path and first_observed_ms against every revision and page.
	a.FirstObserved = map[string]int64{}
	for _, kind := range []string{"order", "event", "position"} {
		var count int64
		if err = db.QueryRowContext(ctx, `SELECT count(DISTINCT record_id) FROM evidence WHERE origin='runtime' AND kind=? AND status='mapped' AND observed IS NOT NULL AND observed> '1970-01-01T00:00:00Z'`, kind).Scan(&count); err != nil {
			return err
		}
		a.FirstObserved[kind] = count
		if count == 0 {
			a.Blockers = append(a.Blockers, "missing_mapped_runtime_"+kind)
		}
	}
	var inconsistent int
	err = db.QueryRowContext(ctx, `SELECT count(*) FROM evidence e LEFT JOIN record r ON r.id=e.record_id WHERE (e.status='mapped')<>(e.record_id IS NOT NULL) OR e.source<>r.source OR e.source_id<>r.source_id`).Scan(&inconsistent)
	if err != nil {
		return err
	}
	if inconsistent > 0 {
		return fmt.Errorf("inconsistent evidence mapping")
	}
	var missing int
	err = db.QueryRowContext(ctx, `SELECT count(*) FROM (SELECT DISTINCT source_id FROM ranking_entry WHERE rank<=100) t LEFT JOIN identity i ON i.origin='runtime' AND i.source='binance_copy' AND i.source_id=t.source_id WHERE i.qualification IS NULL OR i.qualification<>'historical_verified'`).Scan(&missing)
	if err != nil {
		return err
	}
	if missing != 0 {
		a.Blockers = append(a.Blockers, "top100_qualification_mismatch")
	}
	return nil
}

func Accept(ctx context.Context, opt Options, receiptPath string) (Acceptance, error) {
	a := Acceptance{Blockers: []string{}, DecisionBlockers: []string{}}
	var receipts []Receipt
	if receiptPath != "" {
		var err error
		receipts, a.ReceiptDigest, err = readReceipts(receiptPath)
		if err != nil {
			return a, err
		}
	}
	opt.Resume = true
	if _, err := os.Lstat(opt.Output); os.IsNotExist(err) {
		if opt.ExistingOnly {
			return a, fmt.Errorf("report recovery requires existing research database: %w", err)
		}
		if _, err = Build(ctx, opt); err != nil {
			return a, err
		}
	} else if err != nil {
		return a, err
	}
	r, err := Audit(ctx, opt)
	if err != nil {
		return a, err
	}
	a.Report = r
	if err = collect(ctx, opt.Output, &a); err != nil {
		return a, err
	}
	if len(r.Inputs) != 2 {
		a.Blockers = append(a.Blockers, "joint_archive_runtime_required")
	}
	for _, k := range []string{"ranking_publication", "order", "position", "event", "movement", "balance_fact"} {
		if r.Counts[k] == 0 {
			a.Blockers = append(a.Blockers, "missing_"+k)
		}
	}
	for _, k := range []string{"invalid_source_record", "nonobject_archive_evidence", "position:quantity_conflict", "movement:reported_action_conflict"} {
		if r.Quality[k] > 0 {
			a.Blockers = append(a.Blockers, k)
		}
	}
	var pnl int64
	for k, n := range r.Quality {
		if strings.HasPrefix(k, "money:") && strings.Contains(k, "pnl:known:") && !strings.HasSuffix(k, ":unit_unknown") && !strings.Contains(k, "estimated_pnl") {
			pnl += n
		}
		if strings.Contains(k, ":field_issue_observation:invalid:") && n > 0 {
			a.Blockers = append(a.Blockers, k)
		}
	}
	if pnl == 0 {
		a.Blockers = append(a.Blockers, "missing_currency_qualified_pnl")
	}
	if receiptPath != "" {
		cut, e := time.Parse(time.RFC3339Nano, r.PublishedAt)
		if e != nil {
			return a, e
		}
		full, e := replay(ctx, opt.Output, receipts, cut)
		if e != nil {
			return a, e
		}
		for _, x := range receipts {
			if x.AvailableAt.After(cut) {
				full.Excluded["after_publication"]++
			}
		}
		a.ReplayEvents = len(full.Actions)
		a.ReplayExcluded = full.Excluded
		if len(full.Actions) > 1 && full.Actions[0].Available.Before(full.Actions[len(full.Actions)-1].Available) {
			split := full.Actions[0].Available
			var prefix []Receipt
			for _, x := range receipts {
				if !x.AvailableAt.After(split) {
					prefix = append(prefix, x)
				}
			}
			short, e := replay(ctx, opt.Output, prefix, split)
			if e != nil {
				return a, e
			}
			n := sort.Search(len(full.Actions), func(i int) bool { return full.Actions[i].Available.After(split) })
			if !reflect.DeepEqual(short.Actions, full.Actions[:n]) {
				return a, fmt.Errorf("future input changed replay prefix")
			}
			a.PrefixChecked = true
		}
		for k, n := range full.Excluded {
			if n > 0 && k != "duplicate" {
				a.DecisionBlockers = append(a.DecisionBlockers, "receipt:"+k)
			}
		}
	}
	if a.ReplayEvents > 0 && !a.PrefixChecked {
		a.DecisionBlockers = append(a.DecisionBlockers, "need_two_distinct_decision_times")
	} else if !a.PrefixChecked {
		a.DecisionBlockers = append(a.DecisionBlockers, "no_verified_decision_time_sample")
	}
	sort.Strings(a.DecisionBlockers)
	if receiptPath != "" {
		a.Blockers = append(a.Blockers, a.DecisionBlockers...)
	}
	sort.Strings(a.Blockers)
	a.DataEligibleForReview = len(a.Blockers) == 0
	a.EligibleForReview = a.DataEligibleForReview && a.PrefixChecked && len(a.DecisionBlockers) == 0
	return a, nil
}

type Published struct {
	Publication string `json:"publication"`
	Digest      string `json:"digest"`
	Path        string `json:"path"`
}

func catalog(ctx context.Context, path string) (*sql.DB, error) {
	p, e := filepath.Abs(path)
	if e != nil {
		return nil, e
	}
	db, e := sql.Open("sqlite", uri(p, "mode=rwc&_pragma=synchronous(FULL)&_txlock=immediate&_pragma=busy_timeout(5000)"))
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	var app, tables int
	if e = db.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); e == nil {
		e = db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE type='table'").Scan(&tables)
	}
	if e != nil || app != 0x4d303343 && (app != 0 || tables != 0) {
		db.Close()
		return nil, fmt.Errorf("not an M03 catalog")
	}
	_, e = db.ExecContext(ctx, `BEGIN IMMEDIATE; PRAGMA application_id=0x4d303343; CREATE TABLE IF NOT EXISTS releases(id INTEGER PRIMARY KEY,publication TEXT NOT NULL,digest TEXT NOT NULL,path TEXT NOT NULL,activated TEXT NOT NULL); COMMIT;`)
	if e != nil {
		db.Close()
		return nil, e
	}
	return db, nil
}

// Activate appends to an atomic catalog. The newest committed row is the
// current pointer. Rollback restores a previously verified immutable file.
func Activate(ctx context.Context, cat, path string, rollback bool) (Published, error) {
	var p Published
	db, e := catalog(ctx, cat)
	if e != nil {
		return p, e
	}
	defer db.Close()
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		return p, e
	}
	defer tx.Rollback()
	var current Published
	e = tx.QueryRowContext(ctx, "SELECT publication,digest,path FROM releases ORDER BY id DESC LIMIT 1").Scan(&current.Publication, &current.Digest, &current.Path)
	if e != nil && e != sql.ErrNoRows {
		return p, e
	}
	if rollback {
		if e = tx.QueryRowContext(ctx, "SELECT publication,digest,path FROM releases WHERE publication<>? ORDER BY id DESC LIMIT 1", current.Publication).Scan(&p.Publication, &p.Digest, &p.Path); e != nil {
			return p, e
		}
		path = p.Path
	}
	path, e = staticFile(path)
	if e != nil {
		return p, e
	}
	r, e := Inspect(ctx, path)
	if e != nil {
		return p, e
	}
	if rollback && (r.Digest != p.Digest || r.Publication != p.Publication) {
		return p, fmt.Errorf("prior release changed")
	}
	if !rollback {
		check, e := Inspect(ctx, path+".recheck.db")
		if e != nil {
			return p, e
		}
		if check.Publication != r.Publication || check.Digest != r.Digest {
			return p, fmt.Errorf("release lacks matching rebuild")
		}
	}
	p = Published{r.Publication, r.Digest, path}
	if p == current {
		return p, nil
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO releases(publication,digest,path,activated) VALUES(?,?,?,?)", p.Publication, p.Digest, p.Path, fixedUTC(time.Now())); e != nil {
		return p, e
	}
	return p, tx.Commit()
}
