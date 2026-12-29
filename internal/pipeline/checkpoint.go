package pipeline

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Checkpoints are private to the staging file. A cursor is committed in the
// same transaction as its business rows. The immutable input hash pins rowids.
type cursor struct {
	phase            string
	row, done, pages int64
	last             string
}

func (w *writer) save(c cursor) error {
	for k, n := range w.issueCounts {
		if err := w.exec("INSERT INTO input_count VALUES(?,'field_issue_observation',?,?) ON CONFLICT(origin,category,key) DO UPDATE SET n=n+excluded.n", k[0], k[1], n); err != nil {
			return err
		}
	}
	clear(w.issueCounts)
	if err := w.exec("UPDATE checkpoint SET phase=?,rowid_watermark=?,done=?,pages=?,last_key=? WHERE id=1", c.phase, c.row, c.done, c.pages, c.last); err != nil {
		return err
	}
	if err := w.tx.Commit(); err != nil {
		return err
	}
	w.cursor = c
	stageLog(w.progress, fmt.Sprintf("checkpoint %s rows=%d pages=%d", c.phase, c.done, c.pages))
	if w.hook != nil {
		if err := w.hook(c); err != nil {
			return err
		}
	}
	tx, err := w.db.BeginTx(w.ctx, nil)
	if err != nil {
		return err
	}
	w.tx = tx
	// Reject a concurrent writer advancing the stage while this connection
	// was between transactions.
	var other cursor
	if err = w.load(&other); err != nil {
		return err
	}
	if c != other {
		return fmt.Errorf("stage advanced concurrently")
	}
	return nil
}
func (w *writer) load(c *cursor) error {
	return w.tx.QueryRowContext(w.ctx, "SELECT phase,rowid_watermark,done,pages,last_key FROM checkpoint WHERE id=1 AND publication=?", w.pub).Scan(&c.phase, &c.row, &c.done, &c.pages, &c.last)
}

func stageFile(dest string, resume bool) (string, error) {
	if !resume {
		f, e := os.CreateTemp(filepath.Dir(dest), ".m03-stage-*.db")
		if e != nil {
			return "", e
		}
		return f.Name(), f.Close()
	}
	p := dest + ".partial.db"
	f, e := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e == nil {
		return p, f.Close()
	}
	info, err := os.Lstat(p)
	if !os.IsExist(e) || err != nil || !info.Mode().IsRegular() {
		return "", fmt.Errorf("invalid checkpoint file: %w", e)
	}
	return p, nil
}

func (w *writer) initialize(archive, run *snapshot, base string) error {
	var tables int
	if err := w.tx.QueryRowContext(w.ctx, "SELECT count(*) FROM sqlite_master WHERE type='table'").Scan(&tables); err != nil {
		return err
	}
	if tables > 0 {
		if err := w.load(&w.cursor); err != nil {
			return fmt.Errorf("stage input/version mismatch or invalid checkpoint: %w", err)
		}
		stageLog(w.progress, fmt.Sprintf("resuming %s rows=%d", w.phase, w.done))
		return nil
	}
	if err := w.exec(ddl + projectionDDL); err != nil {
		return err
	}
	if err := w.exec("INSERT INTO checkpoint VALUES(1,?,'start',0,0,0,'')", w.pub); err != nil {
		return err
	}
	if archive != nil {
		stageLog(w.progress, "archive identities")
		if err := w.archiveIdentities(archive); err != nil {
			return err
		}
	}
	if run != nil {
		if err := w.runtimeIdentities(run); err != nil {
			return err
		}
	}
	if archive != nil && run != nil {
		var bad int
		if err := w.tx.QueryRowContext(w.ctx, `SELECT count(*) FROM identity a LEFT JOIN identity b ON a.source=b.source AND a.source_id=b.source_id AND b.origin='runtime' WHERE a.origin='archive' AND (b.stable_id IS NULL OR a.stable_id<>b.stable_id OR (a.qualification='historical_verified' AND b.qualification<>'historical_verified'))`).Scan(&bad); err != nil {
			return err
		}
		if bad > 0 {
			return fmt.Errorf("seed identities missing or downgraded: %d", bad)
		}
	}
	if base != "" {
		if archive == nil {
			return fmt.Errorf("incremental base requires frozen archive")
		}
		if err := w.reuseArchive(base, archive); err != nil {
			return err
		}
		return w.save(cursor{phase: "runtime"})
	}
	return w.save(cursor{phase: "revisions"})
}

// Reuse the large immutable partition only after verifying its content and
// exact seed. Mutable snapshot changes (including late data) are replayed.
func (w *writer) reuseArchive(base string, archive *snapshot) error {
	r, err := Inspect(w.ctx, base)
	if err != nil {
		return err
	}
	if len(r.Inputs) == 0 || r.Inputs[0] != archive.Input {
		return fmt.Errorf("base archive mismatch")
	}
	path, err := staticFile(base)
	if err != nil {
		return err
	}
	if err = w.exec("ATTACH DATABASE ? AS prior", uri(path, "mode=ro&immutable=1")); err != nil {
		return err
	}
	w.prior = true
	stageLog(w.progress, "reuse verified archive partition")
	for _, q := range []string{
		"INSERT INTO record SELECT r.* FROM prior.record r WHERE EXISTS(SELECT 1 FROM prior.evidence e WHERE e.record_id=r.id AND e.origin='archive')",
		"INSERT INTO evidence SELECT * FROM prior.evidence WHERE origin='archive'",
		"INSERT INTO input_count SELECT * FROM prior.input_count WHERE origin='archive'",
	} {
		if err = w.exec(q); err != nil {
			return err
		}
	}
	return nil
}
func (w *writer) process(archive, run *snapshot) error {
	if w.phase == "revisions" || w.phase == "evidence" {
		if archive != nil {
			if err := w.archiveEvidence(archive); err != nil {
				return err
			}
		}
		if err := w.save(cursor{phase: "runtime"}); err != nil {
			return err
		}
	}
	if w.phase == "runtime" {
		if run != nil {
			if err := w.runtimeEvidence(run); err != nil {
				return err
			}
		}
		stageLog(w.progress, fmt.Sprintf("runtime unchanged observations reused=%d this invocation", w.reused))
		if err := w.save(cursor{phase: "ranking"}); err != nil {
			return err
		}
	}
	if w.phase == "ranking" {
		if run != nil {
			if err := w.rankings(run); err != nil {
				return err
			}
			if err := w.runtimeCoverage(run); err != nil {
				return err
			}
		}
		if err := w.save(cursor{phase: "derive"}); err != nil {
			return err
		}
	}
	if w.phase == "derive" {
		if err := w.derive(); err != nil {
			return err
		}
		if err := w.save(cursor{phase: "digest"}); err != nil {
			return err
		}
	}
	if w.phase != "digest" {
		return fmt.Errorf("unrecognized checkpoint phase")
	}
	return nil
}

func (w *writer) rate(label string, n, total int64) {
	if w.progress == nil || total <= 0 {
		return
	}
	if w.label != label {
		w.label = label
		w.started = time.Now()
		w.initial = n
	}
	if n != w.initial && n%10000 != 0 && n != total {
		return
	}
	msg := fmt.Sprintf("archive %s %d/%d (%.2f%%)", label, n, total, 100*float64(n)/float64(total))
	if elapsed := time.Since(w.started).Seconds(); n > w.initial && elapsed > 0 {
		speed := float64(n-w.initial) / elapsed
		msg += fmt.Sprintf(" %.1f rows/s stage_eta=%s", speed, (time.Duration(float64(total-n) / speed * 1e9)).Round(time.Second))
	}
	stageLog(w.progress, msg)
}

// Audit resumes an independent rebuild, never reusing incremental base rows.
func rebuild(ctx context.Context, opt Options, actual Report) (Report, error) {
	opt.Base = ""
	opt.Output += ".recheck.db"
	var expected Report
	var err error
	if _, e := os.Stat(opt.Output); e == nil {
		expected, err = Inspect(ctx, opt.Output)
		if err == nil {
			err = verifyInputs(ctx, opt, expected)
		}
	} else {
		if opt.ExistingOnly || !os.IsNotExist(e) {
			return Report{}, fmt.Errorf("independent result unavailable: %w", e)
		}
		expected, err = Build(ctx, opt)
	}
	if err != nil {
		return Report{}, err
	}
	if expected.Publication != actual.Publication || expected.Digest != actual.Digest {
		return Report{}, fmt.Errorf("independent rebuild mismatch")
	}
	actual.RebuildVerified = true
	return actual, nil
}

func verifyInputs(ctx context.Context, opt Options, r Report) error {
	n := 0
	for _, v := range []struct{ kind, path string }{{"archive", opt.Archive}, {"runtime", opt.Runtime}} {
		if v.path == "" {
			continue
		}
		path, err := staticFile(v.path)
		if err != nil {
			return err
		}
		h, _, err := fingerprint(ctx, path)
		if err != nil {
			return err
		}
		if n >= len(r.Inputs) || r.Inputs[n].Kind != v.kind || h != r.Inputs[n].SHA256 {
			return fmt.Errorf("frozen input mismatch")
		}
		n++
	}
	if n == 0 || n != len(r.Inputs) {
		return fmt.Errorf("input set mismatch")
	}
	return nil
}
