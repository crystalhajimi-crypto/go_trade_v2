package legacy

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

type HistoricalProof struct {
	Source                 string
	SourceID               string
	State                  string
	Reason                 string
	RunID                  *int64
	RecordID               *int64
	ResponseID             *int64
	Rank                   *int64
	ObservedAt             *string
	RawSHA256              string
	CandidateKind          string
	CandidateEvidenceCount int64
	CandidateEvidenceRef   *int64
	HistoricalRankRows     int64
}

// HistoricalProof never authorizes a network request. An unresolved candidate
// remains in the review queue even if an older rank row cannot be validated.
func historicalProofs(ctx context.Context, db *sql.DB, mapping Mapping) ([]HistoricalProof, error) {
	ranks, err := rankingProofs(ctx, db)
	if err != nil {
		return nil, err
	}
	radar, err := radarProofs(ctx, db)
	if err != nil {
		return nil, err
	}
	out := make([]HistoricalProof, 0, len(mapping.Candidates))
	for _, c := range mapping.Candidates {
		var p HistoricalProof
		var ok bool
		switch c.Source {
		case "binance_copy":
			p, ok = ranks[c.SourceID]
		case "911quant":
			p, ok = radar[c.SourceID]
		}
		if !ok {
			p = HistoricalProof{Source: c.Source, SourceID: c.SourceID, State: "not_confirmed", Reason: "no_verified_source_evidence"}
			if c.Qualification != "unverified" || c.HistoricalRankRows > 0 {
				p.State = "pending_review"
				p.Reason = "candidate_requires_evidence_review"
			}
		}
		p.CandidateKind, p.CandidateEvidenceCount, p.CandidateEvidenceRef, p.HistoricalRankRows = c.Qualification, c.EvidenceCount, c.EvidenceRef, c.HistoricalRankRows
		out = append(out, p)
	}
	return out, nil
}

func rankingProofs(ctx context.Context, db *sql.DB) (map[string]HistoricalProof, error) {
	// The old published scope is verified again; do not trust the old view.
	rows, err := db.QueryContext(ctx, `SELECT c.id,c.started_at,c.finished_at,c.request_json FROM collection_runs c
JOIN ranking_publications p ON p.run_id=c.id
WHERE p.top_n=1000 AND p.deep_n=100 AND c.source='binance_copy' AND c.kind='ranking'
AND c.time_range='90D' AND c.sort_type='PNL' AND c.sort_order='DESC'
AND c.status='success' AND c.stop_reason IN ('top_limit','reported_end')
AND c.first_total>=1000 AND c.last_total>=1000 AND c.saved_count=1000
AND c.duplicate_count=0 AND c.page_size=30 AND c.pages=34
AND CASE WHEN json_valid(c.request_json) THEN
 json_extract(c.request_json,'$.portfolioType')='PUBLIC' AND json_extract(c.request_json,'$.timeRange')='90D'
 AND json_extract(c.request_json,'$.dataType')='PNL' AND json_extract(c.request_json,'$.order')='DESC'
 AND json_extract(c.request_json,'$.pageNumber')=1 AND json_extract(c.request_json,'$.pageSize')=30
 AND json_extract(c.request_json,'$.favoriteOnly')=0 AND json_extract(c.request_json,'$.hideFull')=0
 AND json_extract(c.request_json,'$.nickname')='' AND json_extract(c.request_json,'$.userAsset')=0 ELSE 0 END
ORDER BY c.finished_at,c.id`)
	if err != nil {
		return nil, err
	}
	type run struct {
		id         int64
		start, end sql.NullString
		request    []byte
	}
	var runs []run
	for rows.Next() {
		var v run
		if err := rows.Scan(&v.id, &v.start, &v.end, &v.request); err != nil {
			rows.Close()
			return nil, err
		}
		runs = append(runs, v)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	out := map[string]HistoricalProof{}
	for _, v := range runs {
		if _, err := rawObject(v.request); err != nil {
			continue
		}
		start, end := knownTime(v.start.String), knownTime(v.end.String)
		if start == nil || end == nil || compareTime(*start, *end) > 0 {
			continue
		}
		rows, err := db.QueryContext(ctx, "SELECT source,source_id,time_range,rank_number,raw_json FROM trader_snapshots WHERE run_id=? ORDER BY rank_number", v.id)
		if err != nil {
			return nil, err
		}
		seen := map[string]bool{}
		top := map[string]HistoricalProof{}
		var count int64
		valid := true
		for rows.Next() {
			var source, id, scope string
			var rank int64
			var raw []byte
			if err := rows.Scan(&source, &id, &scope, &rank, &raw); err != nil {
				rows.Close()
				return nil, err
			}
			count++
			if count > 1000 {
				valid = false
				break
			}
			obj, e := rawObject(raw)
			if source != "binance_copy" || scope != "90D" || id == "" || seen[id] || rank != count || e != nil || rawScalar(obj["leadPortfolioId"]) != id {
				valid = false
			}
			seen[id] = true
			if rank <= 100 && rank >= 1 {
				runID, rankNumber := v.id, rank
				top[id] = HistoricalProof{Source: source, SourceID: id, State: "historical_verified", Reason: "complete_published_top1000_raw_identity", RunID: &runID, Rank: &rankNumber, ObservedAt: end, RawSHA256: archiveHash(raw)}
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		if valid && count == 1000 {
			for id, p := range top {
				if existing, exists := out[id]; !exists || compareTime(*p.ObservedAt, *existing.ObservedAt) < 0 {
					out[id] = p
				}
			}
		}
	}
	return out, nil
}

// Only direct trader/event/history evidence can confirm an identity here.
// Nested position rows lacking a source ID remain evidence, not authorization.
func radarProofs(ctx context.Context, db *sql.DB) (map[string]HistoricalProof, error) {
	rows, err := db.QueryContext(ctx, `WITH linked AS (
 SELECT r.source_id,r.kind,r.id AS record_id,p.id AS response_id,p.endpoint,p.collected_at,c.id AS run_id,c.time_range,
 ROW_NUMBER() OVER (PARTITION BY p.id ORDER BY r.id) AS response_row
 FROM radar_records r JOIN radar_observations o ON o.record_id=r.id
 JOIN radar_responses p ON p.id=o.response_id JOIN collection_runs c ON c.id=p.run_id
 WHERE r.source='911quant' AND c.source='911quant' AND c.kind='radar' AND c.status='success'
 AND r.kind IN ('trader','event','history')
)
SELECT l.source_id,l.kind,l.record_id,r.raw_json,l.response_id,l.endpoint,l.collected_at,
 CASE WHEN l.response_row=1 THEN p.raw_json END,l.run_id,l.time_range
FROM linked l JOIN radar_records r ON r.id=l.record_id
JOIN radar_responses p ON p.id=l.response_id
ORDER BY l.collected_at,l.response_id,l.response_row`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]HistoricalProof{}
	var cachedID int64
	var cachedResponse []byte
	for rows.Next() {
		var id, kind, endpoint, collected, scope string
		var recordID, responseID, runID int64
		var raw, response []byte
		if err := rows.Scan(&id, &kind, &recordID, &raw, &responseID, &endpoint, &collected, &response, &runID, &scope); err != nil {
			return nil, err
		}
		if responseID != cachedID || cachedResponse == nil {
			if len(response) == 0 {
				return nil, fmt.Errorf("missing first radar response payload")
			}
			cachedID, cachedResponse = responseID, response
		}
		if p, ok := out[id]; ok && p.ObservedAt != nil && compareTime(collected, *p.ObservedAt) >= 0 {
			continue
		}
		t := knownTime(collected)
		obj, e := rawObject(raw)
		field := "traderId"
		if kind == "trader" {
			field = "id"
		}
		if e != nil || id == "" || rawScalar(obj[field]) != id || t == nil {
			continue
		}
		if scope == "global" && endpoint != "traders" && endpoint != "events" && endpoint != "history" {
			continue
		}
		if scope != "global" && (scope != id || endpoint != "traders/"+id) {
			continue
		}
		if !radarContains(endpoint, kind, id, raw, cachedResponse) {
			continue
		}
		rid, pid, cid := recordID, responseID, runID
		out[id] = HistoricalProof{Source: "911quant", SourceID: id, State: "historical_verified", Reason: "successful_radar_response_direct_identity", RunID: &cid, RecordID: &rid, ResponseID: &pid, ObservedAt: t, RawSHA256: archiveHash(raw)}
	}
	return out, rows.Err()
}

func radarContains(endpoint, kind, id string, raw, response []byte) bool {
	if !json.Valid(response) {
		return false
	}
	// The old adapter stores json.RawMessage rows. Exact bytes (ignoring only
	// surrounding whitespace) are a stronger proof than reserialized floats.
	same := func(b []byte) bool { return bytes.Equal(bytes.TrimSpace(b), bytes.TrimSpace(raw)) }
	inArray := func(b []byte) bool {
		var items []json.RawMessage
		if len(b) == 0 || json.Unmarshal(b, &items) != nil {
			return false
		}
		for _, item := range items {
			if same(item) {
				return true
			}
		}
		return false
	}
	history := func(b []byte) bool {
		obj, e := rawObject(b)
		return e == nil && inArray(obj["rows"])
	}
	switch endpoint {
	case "traders":
		obj, e := rawObject(response)
		return kind == "trader" && e == nil && inArray(obj["traders"])
	case "events":
		return kind == "event" && inArray(response)
	case "history":
		return kind == "history" && history(response)
	default:
		if !strings.HasPrefix(endpoint, "traders/") || endpoint != "traders/"+id {
			return false
		}
		obj, e := rawObject(response)
		if e != nil || rawScalar(obj["id"]) != id {
			return false
		}
		switch kind {
		case "trader":
			return same(response)
		case "event":
			return inArray(obj["events"])
		case "history":
			return history(obj["history"])
		}
	}
	return false
}

func compareTime(a, b string) int {
	x, e1 := time.Parse(time.RFC3339Nano, a)
	y, e2 := time.Parse(time.RFC3339Nano, b)
	if e1 != nil || e2 != nil {
		return 1
	}
	return x.Compare(y)
}

func validateProof(p HistoricalProof) error {
	if p.State == "historical_verified" && (p.RunID == nil || p.ObservedAt == nil || p.RawSHA256 == "") {
		return fmt.Errorf("verified proof missing evidence")
	}
	return nil
}
