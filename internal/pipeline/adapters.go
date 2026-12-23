package pipeline

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

func verifyIdentity(source, id, stable, qualification string) error {
	k := domain.SourceTraderKey{Source: domain.SourceID(source), ExternalID: id}
	b, _ := json.Marshal(struct{ Source, ID string }{source, id})
	if k.Validate() != nil || stable != digest(b) {
		return fmt.Errorf("identity hash mismatch")
	}
	switch qualification {
	case "historical_verified", "pending_review", "not_confirmed":
		return nil
	}
	return fmt.Errorf("unknown historical qualification")
}
func (w *writer) archiveIdentities(s *snapshot) error {
	rows, err := s.db.QueryContext(w.ctx, `SELECT s.source,s.source_id,s.stable_id,p.state,p.proof
FROM m01_source_identity s LEFT JOIN m01_historical_proof p ON p.source=s.source AND p.source_id=s.source_id AND p.import_id=? ORDER BY s.source,s.source_id`, s.ImportID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var source, id, stable, state string
		var proof []byte
		if err = rows.Scan(&source, &id, &stable, &state, &proof); err != nil {
			return err
		}
		if err = verifyIdentity(source, id, stable, state); err != nil {
			return err
		}
		if len(proof) == 0 || !json.Valid(proof) {
			return fmt.Errorf("missing archive proof")
		}
		if err = w.exec("INSERT INTO identity VALUES(?,?,?,?,?,?,NULL)", "archive", source, id, stable, state, s.ImportID+":"+digest(proof)); err != nil {
			return err
		}
	}
	return rows.Err()
}
func (w *writer) runtimeIdentities(s *snapshot) error {
	rows, err := s.db.QueryContext(w.ctx, "SELECT source,source_id,stable_id,qualification,proof_ref,qualified_at_ms FROM m01_member ORDER BY source,source_id")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var source, id, stable, state, proof string
		var qualified *int64
		if err = rows.Scan(&source, &id, &stable, &state, &proof, &qualified); err != nil {
			return err
		}
		if err = verifyIdentity(source, id, stable, state); err != nil {
			return err
		}
		if state == "historical_verified" && proof == "" {
			return fmt.Errorf("runtime historical qualification lacks proof reference")
		}
		if err = w.exec("INSERT INTO identity VALUES(?,?,?,?,?,?,?)", "runtime", source, id, stable, state, proof, qualified); err != nil {
			return err
		}
	}
	return rows.Err()
}

// Drive each correlated lookup from the evidence index. With a single
// import, searching by import_id first replays the entire import per row.
// Physical scan order is irrelevant: resultDigest sorts by stable keys.
const archiveEvidenceSQL = `SELECT e.rowid,e.id,e.source,e.source_id,e.dataset,e.record_key,e.raw_hash,e.payload,
 EXISTS(SELECT 1 FROM m01_legacy_revision v INDEXED BY m01_revision_evidence CROSS JOIN m01_import_row i INDEXED BY m01_import_revision USING(row_key,revision) WHERE v.evidence_id=e.id AND i.import_id=?),
 (SELECT min(rtrim(v.observed_at,'Z')) || 'Z' FROM m01_legacy_revision v INDEXED BY m01_revision_evidence CROSS JOIN m01_import_row i INDEXED BY m01_import_revision USING(row_key,revision) WHERE v.evidence_id=e.id AND i.import_id=?)
FROM m01_raw_evidence e WHERE e.rowid>? ORDER BY e.rowid`

func (w *writer) archiveEvidence(s *snapshot) error {
	stageLog(w.progress, "archive revision counts")
	// Count all imported revisions, including relation-only radar observations.
	// These are NOT zero-valued standard trades; raw-only links preserve provenance.
	var total, evidenceTotal int64
	if err := s.db.QueryRowContext(w.ctx, `SELECT (SELECT count(*) FROM m01_import_row WHERE import_id=?),(SELECT count(*) FROM m01_raw_evidence)`, s.ImportID).Scan(&total, &evidenceTotal); err != nil {
		return err
	}
	if w.phase == "revisions" {
		rows, err := s.db.QueryContext(w.ctx, `SELECT v.rowid,v.dataset,v.raw_kind,v.issue FROM m01_legacy_revision v NOT INDEXED CROSS JOIN m01_import_row i INDEXED BY m01_import_revision USING(row_key,revision) WHERE i.import_id=? AND v.rowid>? ORDER BY v.rowid`, s.ImportID, w.row)
		if err != nil {
			return err
		}
		counts := make(map[string]int64)
		n := w.done
		var row int64
		flush := func() error {
			for k, count := range counts {
				if err := w.tally("archive", "legacy_revision", k, count); err != nil {
					return err
				}
			}
			clear(counts)
			return nil
		}
		for rows.Next() {
			var dataset, kind, issue string
			if err = rows.Scan(&row, &dataset, &kind, &issue); err != nil {
				rows.Close()
				return err
			}
			if issue == "" {
				issue = "none"
			}
			counts[dataset+"/"+kind+"/"+issue]++
			n++
			w.rate("revisions", n, total)
			if n%w.batch == 0 {
				if err = flush(); err == nil {
					err = w.save(cursor{phase: "revisions", row: row, done: n})
				}
				if err != nil {
					rows.Close()
					return err
				}
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if n != total {
			return fmt.Errorf("archive revision count mismatch: %d/%d", n, total)
		}
		if err = flush(); err != nil {
			return err
		}
		if err = w.save(cursor{phase: "evidence"}); err != nil {
			return err
		}
	}
	stageLog(w.progress, "archive evidence mapping")
	// M01 writes canonical UTC RFC3339Nano. Strip Z before lexical MIN:
	// a whole second must sort before every fractional part of that second.
	// Concatenation preserves NULL when there are no known observations.
	rows, err := s.db.QueryContext(w.ctx, archiveEvidenceSQL, s.ImportID, s.ImportID, w.row)
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := w.done
	var row int64
	for rows.Next() {
		var pointer, source, id, kind, logical, h string
		var payload []byte
		var linked bool
		var observed *string
		if err = rows.Scan(&row, &pointer, &source, &id, &kind, &logical, &h, &payload, &linked, &observed); err != nil {
			return err
		}
		seen++
		if seen == 1 {
			stageLog(w.progress, "first archive evidence fetched")
		}
		raw, e := unpack(payload)
		if e != nil {
			return e
		}
		if !linked || digest(raw) != h || key(source, id, kind, logical, h) != pointer {
			return fmt.Errorf("archive raw evidence hash/link mismatch")
		}
		v, e := decode(raw)
		if e != nil {
			return e
		}
		m, e := object(v)
		if e != nil {
			if err = w.exec("INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?,NULL,?,NULL)", "archive", pointer, "", source, id, kind, logical, h, "nonobject_archive_evidence"); err != nil {
				return err
			}
			if err = w.evidenceProgress(seen, evidenceTotal, row); err != nil {
				return err
			}
			continue
		}
		approved, e := w.qualified("archive", source, id)
		if e != nil {
			return e
		}
		if _, e = w.put("archive", pointer, "", source, id, kind, logical, h, observed, m, approved); e != nil {
			return e
		}
		if err = w.evidenceProgress(seen, evidenceTotal, row); err != nil {
			return err
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if seen != evidenceTotal {
		return fmt.Errorf("archive evidence count mismatch: %d/%d", seen, evidenceTotal)
	}
	return nil
}

func (w *writer) evidenceProgress(n, total, row int64) error {
	w.rate("evidence", n, total)
	if n%w.batch == 0 {
		return w.save(cursor{phase: "evidence", row: row, done: n})
	}
	return nil
}

// Collector paths are simple slash-delimited keys/array indices, not arbitrary
// JSONPath expressions. Empty path is the complete object.
func pathValue(v any, path string) (any, error) {
	if path == "" {
		return v, nil
	}
	if !strings.HasPrefix(path, "/") || len(path) > 1024 {
		return nil, fmt.Errorf("bad evidence path")
	}
	for _, s := range strings.Split(path[1:], "/") {
		switch x := v.(type) {
		case map[string]any:
			var exists bool
			v, exists = x[s]
			if !exists {
				return nil, fmt.Errorf("missing evidence object key")
			}
		case []any:
			i, e := strconv.Atoi(s)
			if e != nil || i < 0 || i >= len(x) || strconv.Itoa(i) != s {
				return nil, fmt.Errorf("invalid evidence array index")
			}
			v = x[i]
		default:
			return nil, fmt.Errorf("invalid evidence path type")
		}
	}
	return v, nil
}

func canonical(v any) (string, error) {
	b, e := json.Marshal(v)
	if e != nil {
		return "", e
	}
	return digest(b), nil
}

func (w *writer) runtimeEvidence(s *snapshot) error {
	var total, missing int64
	if err := s.db.QueryRowContext(w.ctx, "SELECT count(*) FROM m01_deep_observation").Scan(&total); err != nil {
		return err
	}
	if err := s.db.QueryRowContext(w.ctx, `SELECT count(*) FROM m01_deep_revision d WHERE NOT EXISTS(SELECT 1 FROM m01_deep_observation o WHERE o.request_id=d.first_request AND o.path=d.first_path AND o.source=d.source AND o.source_id=d.source_id AND o.kind=d.kind AND o.record_key=d.record_key AND o.content_hash=d.content_hash AND o.observed_ms=d.first_observed_ms)`).Scan(&missing); err != nil {
		return err
	}
	if missing != 0 {
		return fmt.Errorf("runtime first observation linkage mismatch")
	}
	// One request at a time avoids materializing repeated response payloads.
	last, seen, seenPages := w.last, w.done, w.pages
	for {
		var req, source, subject, endpoint, outcome, hash string
		var observed int64
		var count, http int
		var raw []byte
		err := s.db.QueryRowContext(w.ctx, `SELECT p.request_id,j.source,j.source_id,j.endpoint,r.outcome,r.response_hash,p.observed_ms,p.count,r.http_status,b.raw
FROM m01_deep_page p JOIN m01_deep_job j ON j.id=p.job_id JOIN m01_deep_attempt a ON a.request_id=p.request_id AND a.job_id=p.job_id AND a.page=p.page JOIN m01_request r ON p.request_id=r.id JOIN m01_payload b ON b.hash=r.response_hash
WHERE p.request_id>? AND r.source=j.source AND r.endpoint=j.endpoint ORDER BY p.request_id LIMIT 1`, last).Scan(&req, &source, &subject, &endpoint, &outcome, &hash, &observed, &count, &http, &raw)
		if err == sql.ErrNoRows {
			break
		}
		if err != nil {
			return err
		}
		last = req
		seenPages++
		if outcome != "success" || http != 200 || observed <= 0 || count < 0 || count > 10000 || digest(raw) != hash {
			return fmt.Errorf("invalid deep page receipt")
		}
		v, err := decode(raw)
		if err != nil {
			return err
		}
		rows, err := s.db.QueryContext(w.ctx, `SELECT o.path,o.source,o.source_id,o.kind,o.record_key,o.content_hash,o.observed_ms,d.first_observed_ms
FROM m01_deep_observation o JOIN m01_deep_revision d USING(source,source_id,kind,record_key,content_hash)
WHERE o.request_id=? ORDER BY o.path`, req)
		if err != nil {
			return err
		}
		n := 0
		for rows.Next() {
			var path, src, id, kind, logical, content string
			var at, first int64
			if err = rows.Scan(&path, &src, &id, &kind, &logical, &content, &at, &first); err != nil {
				rows.Close()
				return err
			}
			if src != source || at != observed || first > at || (source == "binance_copy" && subject != id) {
				rows.Close()
				return fmt.Errorf("deep observation receipt mismatch")
			}
			rawObj, e := pathValue(v, path)
			if e != nil {
				rows.Close()
				return e
			}
			m, e := object(rawObj)
			if e != nil {
				rows.Close()
				return e
			}
			h, e := canonical(m)
			if e != nil || h != content {
				rows.Close()
				return fmt.Errorf("runtime record canonical hash mismatch")
			}
			if e = verifyRuntimeLogical(source, subject, endpoint, kind, logical, path, id, h, m); e != nil {
				rows.Close()
				return e
			}
			approved, e := w.qualified("runtime", src, id)
			if e != nil {
				rows.Close()
				return e
			}
			ts := time.UnixMilli(at).UTC().Format(time.RFC3339Nano)
			if approved && w.prior {
				reused, err := w.priorObservation(req, path, src, id, kind, logical, hash, h, ts)
				if err != nil {
					rows.Close()
					return err
				}
				if reused {
					n++
					continue
				}
			}
			if _, e = w.put("runtime", req, path, src, id, kind, logical, hash, &ts, m, approved); e != nil {
				rows.Close()
				return e
			}
			n++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if n != count {
			return fmt.Errorf("deep page observation count mismatch")
		}
		seen += int64(n)
		w.rate("runtime observations", seen, total)
		if seen-w.done >= w.batch || seenPages-w.pages >= 100 {
			if err = w.save(cursor{phase: "runtime", done: seen, pages: seenPages, last: last}); err != nil {
				return err
			}
		}
	}
	var pages, revisions int64
	if err := s.db.QueryRowContext(w.ctx, "SELECT (SELECT count(*) FROM m01_deep_page),(SELECT count(*) FROM m01_deep_revision)").Scan(&pages, &revisions); err != nil {
		return err
	}
	if seenPages != pages {
		return fmt.Errorf("runtime deep page count mismatch")
	}
	if err := w.tally("runtime", "deep", "revisions", revisions); err != nil {
		return err
	}
	if seen != total {
		return fmt.Errorf("runtime observation total mismatch")
	}
	if err := w.tally("runtime", "deep", "observations", seen); err != nil {
		return err
	}
	return nil
}

func (w *writer) runtimeCoverage(s *snapshot) error {
	for _, item := range []struct{ q, kind string }{
		{`SELECT source,source_id,endpoint,job_id,covered_from_ms,covered_through_ms,'source_reported_watermark' FROM m01_deep_watermark ORDER BY 1,2,3`, "watermark"},
		{`SELECT j.source,j.source_id,j.endpoint,g.job_id,g.window_start_ms,g.window_end_ms,CASE WHEN g.resolved_by IS NULL THEN g.reason ELSE 'resolved:'||g.reason END FROM m01_deep_gap g JOIN m01_deep_job j ON j.id=g.job_id ORDER BY 1,2,3,4`, "gap"},
	} {
		rows, err := s.db.QueryContext(w.ctx, item.q)
		if err != nil {
			return err
		}
		for rows.Next() {
			var source, id, endpoint, ref, quality string
			var from, to *int64
			if err = rows.Scan(&source, &id, &endpoint, &ref, &from, &to, &quality); err != nil {
				rows.Close()
				return err
			}
			if err = w.exec("INSERT INTO coverage VALUES(?,?,?,?,?,?,?,?)", source, id, endpoint, ref, item.kind, from, to, quality); err != nil {
				rows.Close()
				return err
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
	}
	rows, err := s.db.QueryContext(w.ctx, "SELECT source,endpoint,state,count(*) FROM m01_deep_job GROUP BY 1,2,3 ORDER BY 1,2,3")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var src, endpoint, state string
		var n int64
		if err = rows.Scan(&src, &endpoint, &state, &n); err != nil {
			return err
		}
		if err = w.tally("runtime", "job_state", src+"/"+endpoint+"/"+state, n); err != nil {
			return err
		}
	}
	return rows.Err()
}

func verifyRuntimeLogical(source, subject, endpoint, kind, logical, path, id, h string, m map[string]any) error {
	var want string
	if source == "binance_copy" {
		if subject != id {
			return fmt.Errorf("Binance subject mismatch")
		}
		switch endpoint {
		case "detail":
			if kind != "detail" || path != "/data" {
				return fmt.Errorf("detail pointer mismatch")
			}
			want = "profile"
		case "orders":
			if kind != "order" || !strings.HasPrefix(path, "/data/list/") {
				return fmt.Errorf("order pointer mismatch")
			}
			want = h
		case "positions":
			if kind != "position" || !strings.HasPrefix(path, "/data/list/") {
				return fmt.Errorf("position pointer mismatch")
			}
			want = str(m["positionId"])
		case "copiers":
			if kind != "copier" || !strings.HasPrefix(path, "/data/list/") {
				return fmt.Errorf("copier pointer mismatch")
			}
			want = str(m["copyPortfolioId"])
		default:
			return fmt.Errorf("unknown Binance endpoint")
		}
	} else if source == "911quant" {
		switch kind {
		case "trader":
			if scalar(m["id"]) != id {
				return fmt.Errorf("radar profile identity mismatch")
			}
			want = "profile"
		case "position":
			if str(m["symbol"]) == "" || str(m["side"]) == "" {
				return fmt.Errorf("radar position identity missing")
			}
			want = str(m["symbol"]) + ":" + str(m["side"])
		case "event", "history":
			if scalar(m["traderId"]) != id {
				return fmt.Errorf("radar event identity mismatch")
			}
			switch v := m["id"].(type) {
			case string:
				want = "s:" + v
			case json.Number:
				want = "n:" + v.String()
			}
		default:
			return fmt.Errorf("unknown radar evidence kind")
		}
		if endpoint == "trader_detail" && subject != id {
			return fmt.Errorf("radar subject mismatch")
		}
	} else {
		return fmt.Errorf("unknown runtime source")
	}
	if want == "" || want != logical {
		return fmt.Errorf("runtime logical key mismatch")
	}
	return nil
}
