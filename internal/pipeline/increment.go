package pipeline

import (
	"database/sql"
	"encoding/json"
	"fmt"
)

// Reuse only identical, still-qualified observations. A full snapshot is
// checked for backfill, edits and omissions; a last-timestamp filter would
// silently drop late arrivals. Recompute all aggregates from the current set.
func (w *writer) priorObservation(req, path, src, id, kind, logical, rawHash, content, observed string) (bool, error) {
	if !w.prior {
		return false, nil
	}
	var normalized []byte
	err := w.tx.QueryRowContext(w.ctx, `SELECT r.normalized FROM prior.evidence e JOIN prior.record r ON r.id=e.record_id
 WHERE e.origin='runtime' AND e.pointer=? AND e.path=? AND e.source=? AND e.source_id=? AND e.kind=? AND e.logical_key=? AND e.raw_hash=? AND e.observed=? AND e.status='mapped' AND r.content_hash=?`, req, path, src, id, kind, logical, rawHash, observed, content).Scan(&normalized)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var r Record
	if err = json.Unmarshal(normalized, &r); err != nil {
		return false, err
	}
	if r.ID != key(src, id, kind, content) || r.Kind != kind || r.ContentHash != content || string(r.Trader.Source) != src || r.Trader.ExternalID != id {
		return false, fmt.Errorf("prior observation mismatch")
	}
	if err = w.exec("INSERT INTO record VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING", r.ID, src, id, kind, content, normalized); err != nil {
		return false, err
	}
	for _, issue := range r.Issues {
		if err = w.tally("runtime", "field_issue_observation", issue, 1); err != nil {
			return false, err
		}
	}
	if err = w.exec("INSERT INTO evidence VALUES('runtime',?,?,?,?,?,?,?,?,'mapped',?)", req, path, src, id, kind, logical, rawHash, observed, r.ID); err != nil {
		return false, err
	}
	w.reused++
	return true, nil
}
