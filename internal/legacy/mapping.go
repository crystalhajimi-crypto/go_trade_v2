package legacy

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

type Candidate struct {
	Source             string
	SourceID           string
	LegacyTraderID     string
	Qualification      string
	EvidenceCount      int64
	EvidenceRef        *int64
	HistoricalRankRows int64
}

type Mapping struct {
	DatabaseSHA256 string
	Candidates     []Candidate
}

// MappingPlan is a candidate inventory, not runtime authorization. Only the
// source-local key is mapped; old canonical identity links never propagate eligibility.
func MappingPlan(ctx context.Context, path string) (Mapping, error) {
	report, err := Audit(ctx, path)
	if err != nil {
		return Mapping{}, err
	}
	return mappingFromReport(ctx, path, report)
}

func mappingFromReport(ctx context.Context, path string, report Report) (Mapping, error) {
	var m Mapping
	err := inspect(ctx, path, func(db *sql.DB, hash string, _ int64) error {
		if hash != report.SHA256 {
			return fmt.Errorf("database changed since audit")
		}
		m.DatabaseSHA256 = hash
		var violations int
		rows, err := db.QueryContext(ctx, "PRAGMA foreign_key_check")
		if err != nil {
			return err
		}
		for rows.Next() {
			violations++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if violations != 0 {
			return fmt.Errorf("foreign key violations: %d", violations)
		}
		// Revalidate publication structure instead of trusting a stored view or
		// a manually assigned pool. Older/unpublished histories remain unverified.
		rows, err = db.QueryContext(ctx, `
WITH valid_runs AS (
 SELECT p.run_id FROM ranking_publications p JOIN collection_runs c ON c.id=p.run_id
 WHERE p.top_n=1000 AND p.deep_n=100 AND c.source='binance_copy' AND c.kind='ranking'
 AND c.time_range='90D' AND c.sort_type='PNL' AND c.sort_order='DESC'
 AND c.status='success' AND c.stop_reason IN ('top_limit','reported_end')
 AND c.finished_at IS NOT NULL AND c.finished_at>=c.started_at
 AND c.first_total>=1000 AND c.last_total>=1000 AND c.saved_count=1000
 AND c.duplicate_count=0 AND c.page_size=30 AND c.pages=34
 AND CASE WHEN json_valid(c.request_json) THEN
 json_extract(c.request_json,'$.portfolioType')='PUBLIC' AND json_extract(c.request_json,'$.timeRange')='90D'
 AND json_extract(c.request_json,'$.dataType')='PNL' AND json_extract(c.request_json,'$.order')='DESC'
 AND json_extract(c.request_json,'$.pageNumber')=1 AND json_extract(c.request_json,'$.pageSize')=30
 AND json_extract(c.request_json,'$.favoriteOnly')=0 AND json_extract(c.request_json,'$.hideFull')=0
 AND json_extract(c.request_json,'$.nickname')='' AND json_extract(c.request_json,'$.userAsset')=0 ELSE 0 END
 AND 1000=(SELECT count(*) FROM trader_snapshots s WHERE s.run_id=p.run_id)
 AND 1000=(SELECT count(DISTINCT s.rank_number) FROM trader_snapshots s WHERE s.run_id=p.run_id AND s.source='binance_copy' AND s.time_range='90D' AND s.rank_number BETWEEN 1 AND 1000)
), evidence AS (
 SELECT s.source,s.source_id,count(*) n,min(s.run_id) ref FROM trader_snapshots s JOIN valid_runs v ON v.run_id=s.run_id
 WHERE s.source='binance_copy' AND s.rank_number BETWEEN 1 AND 100 AND json_valid(s.raw_json)
 GROUP BY s.source,s.source_id
 UNION ALL
 SELECT r.source,r.source_id,count(DISTINCT r.id) n,min(r.id) ref FROM radar_records r
 JOIN radar_observations o ON o.record_id=r.id JOIN radar_responses p ON p.id=o.response_id
 JOIN collection_runs c ON c.id=p.run_id
 WHERE r.source='911quant' AND c.source='911quant' AND c.kind='radar' AND c.status='success'
 AND json_valid(r.raw_json) AND json_valid(p.raw_json)
 GROUP BY r.source,r.source_id
)
SELECT t.source,t.source_id,t.trader_id,coalesce(e.n,0),e.ref,
 (SELECT count(*) FROM trader_snapshots s JOIN collection_runs c ON c.id=s.run_id
  WHERE s.source=t.source AND s.source_id=t.source_id AND s.source='binance_copy'
  AND c.source='binance_copy' AND c.kind='ranking' AND c.status='success' AND s.rank_number BETWEEN 1 AND 100)
FROM trader_sources t LEFT JOIN evidence e ON e.source=t.source AND e.source_id=t.source_id
ORDER BY t.source,t.source_id`)
		if err != nil {
			return fmt.Errorf("legacy schema or evidence query: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var c Candidate
			if err := rows.Scan(&c.Source, &c.SourceID, &c.LegacyTraderID, &c.EvidenceCount, &c.EvidenceRef, &c.HistoricalRankRows); err != nil {
				return err
			}
			key := domain.SourceTraderKey{Source: domain.SourceID(c.Source), ExternalID: c.SourceID}
			if err := key.Validate(); err != nil {
				return err
			}
			c.Qualification = "unverified"
			if c.EvidenceCount > 0 {
				switch c.Source {
				case "binance_copy":
					c.Qualification = "historical_top100_candidate"
				case "911quant":
					c.Qualification = "historical_911quant_candidate"
				}
			}
			m.Candidates = append(m.Candidates, c)
		}
		return rows.Err()
	})
	if err != nil {
		return Mapping{}, err
	}
	return m, nil
}
