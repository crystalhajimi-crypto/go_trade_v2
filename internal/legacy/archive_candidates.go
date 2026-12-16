package legacy

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

// Review is an evidence inventory, not a decision to grant or reject eligibility.
type CandidateReview struct {
	Source   string
	SourceID string
	State    string
	Ranks    []ReviewRank
}

type ReviewRank struct {
	RunID        int64
	Rank         int64
	Scope        *string
	SortType     *string
	SortOrder    *string
	RunStatus    *string
	StopReason   *string
	StartedAt    *string
	FinishedAt   *string
	Published    bool
	RawJSONValid bool
	RawIDMatches bool
	RequestJSON  *string
}

func reviewCandidates(ctx context.Context, path string, mapping Mapping) ([]CandidateReview, error) {
	var result []CandidateReview
	err := inspect(ctx, path, func(db *sql.DB, hash string, _ int64) error {
		if hash != mapping.DatabaseSHA256 {
			return fmt.Errorf("candidate snapshot changed")
		}
		for _, candidate := range mapping.Candidates {
			if candidate.Qualification != "unverified" || candidate.HistoricalRankRows == 0 {
				continue
			}
			review := CandidateReview{Source: candidate.Source, SourceID: candidate.SourceID, State: "pending_review"}
			rows, err := db.QueryContext(ctx, `SELECT s.run_id,s.rank_number,s.time_range,c.sort_type,c.sort_order,c.status,c.stop_reason,
c.started_at,c.finished_at,EXISTS(SELECT 1 FROM ranking_publications p WHERE p.run_id=s.run_id),
CASE WHEN json_valid(s.raw_json) THEN 1 ELSE 0 END,
CASE WHEN json_valid(s.raw_json) THEN coalesce(CAST(json_extract(s.raw_json,'$.leadPortfolioId') AS TEXT)=s.source_id,0) ELSE 0 END,
c.request_json
FROM trader_snapshots s LEFT JOIN collection_runs c ON c.id=s.run_id
WHERE s.source=? AND s.source_id=? AND s.rank_number BETWEEN 1 AND 100
ORDER BY s.run_id,s.rank_number LIMIT 10001`, candidate.Source, candidate.SourceID)
			if err != nil {
				return err
			}
			for rows.Next() {
				var rank ReviewRank
				if err := rows.Scan(&rank.RunID, &rank.Rank, &rank.Scope, &rank.SortType, &rank.SortOrder, &rank.RunStatus,
					&rank.StopReason, &rank.StartedAt, &rank.FinishedAt, &rank.Published, &rank.RawJSONValid, &rank.RawIDMatches, &rank.RequestJSON); err != nil {
					rows.Close()
					return err
				}
				review.Ranks = append(review.Ranks, rank)
				if len(review.Ranks) > 10000 {
					rows.Close()
					return fmt.Errorf("candidate review exceeds limit; manual review required")
				}
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return err
			}
			if len(review.Ranks) == 0 {
				return fmt.Errorf("candidate rank evidence missing")
			}
			result = append(result, review)
		}
		return nil
	})
	return result, err
}

func archiveCandidates(ctx context.Context, db *storage.DB, mapping Mapping, reviews []CandidateReview, verifyOnly bool, counts map[string]int) error {
	type sourceKey struct{ Source, ID string }
	byKey := map[sourceKey]CandidateReview{}
	for _, review := range reviews {
		byKey[sourceKey{review.Source, review.SourceID}] = review
	}
	for start := 0; start < len(mapping.Candidates); start += archivePageRows {
		end := start + archivePageRows
		if end > len(mapping.Candidates) {
			end = len(mapping.Candidates)
		}
		page := mapping.Candidates[start:end]
		process := func(q archiveQuery, tx *sql.Tx) error {
			for _, c := range page {
				key := sourceKey{c.Source, c.SourceID}
				keyJSON, err := json.Marshal(key)
				if err != nil {
					return err
				}
				id := archiveHash(keyJSON)
				payload, err := json.Marshal(c)
				if err != nil {
					return err
				}
				var reviewJSON = []byte("null")
				state := c.Qualification
				if review, ok := byKey[key]; ok {
					reviewJSON, err = json.Marshal(review)
					if err != nil {
						return err
					}
					state = "pending_review"
				}
				if tx != nil {
					if _, err := tx.ExecContext(ctx, "INSERT INTO m01_archive_candidates VALUES(?,?,?,?,?) ON CONFLICT(source,source_id) DO NOTHING", c.Source, c.SourceID, id, payload, reviewJSON); err != nil {
						return err
					}
				}
				var storedID string
				var storedPayload, storedReview []byte
				if err := q.QueryRowContext(ctx, "SELECT stable_id,payload,review FROM m01_archive_candidates WHERE source=? AND source_id=?", c.Source, c.SourceID).
					Scan(&storedID, &storedPayload, &storedReview); err != nil {
					return err
				}
				if storedID != id || string(storedPayload) != string(payload) || string(storedReview) != string(reviewJSON) {
					return fmt.Errorf("candidate evidence mismatch")
				}
				counts[state]++
			}
			return nil
		}
		var err error
		if verifyOnly {
			err = db.Query(ctx, func(c *sql.Conn) error { return process(c, nil) })
		} else {
			err = db.Write(ctx, func(tx *sql.Tx) error { return process(tx, tx) })
		}
		if err != nil {
			return err
		}
	}
	return db.Query(ctx, func(c *sql.Conn) error {
		var count int
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_archive_candidates").Scan(&count); err != nil {
			return err
		}
		if count != len(mapping.Candidates) {
			return fmt.Errorf("candidate count mismatch")
		}
		return nil
	})
}
