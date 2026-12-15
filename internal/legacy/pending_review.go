package legacy

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

type PendingRankEvidence struct {
	ReviewRank
	Source, Kind, RunScope                          *string
	Pages, PageSize                                 *int64
	FirstTotal, LastTotal                           *int64
	Saved, Duplicates                               *int64
	PublishedTop, PublishedDeep                     *int64
	Rows, UniqueIDs, UniqueRanks, RawIDMatchesCount int64
	MinRank, MaxRank                                *int64
	RawSHA256                                       string
}

type PendingIdentityEvidence struct {
	Source, SourceID string
	State            string
	Ranks            []PendingRankEvidence
}

type PendingReviewReport struct {
	MainSHA256 string
	Candidates []PendingIdentityEvidence
	Decision   string
}

// ReviewPending uses the archived candidate inventory only to locate the
// unresolved identities. It re-reads their original ranking evidence from
// the bound immutable snapshot, and never creates or changes eligibility.
func ReviewPending(ctx context.Context, mainPath, stagePath string) (PendingReviewReport, error) {
	out := PendingReviewReport{Decision: "pending_review_no_authorization"}
	var mapping Mapping
	var stored []CandidateReview
	err := inspect(ctx, stagePath, func(db *sql.DB, _ string, _ int64) error {
		var version, complete int
		var ddl string
		if err := db.QueryRowContext(ctx, "SELECT version,ddl_hash,main_hash,complete FROM m01_archive_meta WHERE id=1").Scan(&version, &ddl, &mapping.DatabaseSHA256, &complete); err != nil {
			return err
		}
		if version != archiveVersion || ddl != archiveHash([]byte(archiveDDL)) || complete != 1 {
			return fmt.Errorf("stage is not a completed supported archive")
		}
		rows, err := db.QueryContext(ctx, "SELECT payload,review FROM m01_archive_candidates WHERE CAST(review AS TEXT)<>'null' ORDER BY source,source_id")
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var payload, review []byte
			if err := rows.Scan(&payload, &review); err != nil {
				return err
			}
			var c Candidate
			var v CandidateReview
			if err := json.Unmarshal(payload, &c); err != nil {
				return err
			}
			if err := json.Unmarshal(review, &v); err != nil {
				return err
			}
			if c.Qualification != "unverified" || c.HistoricalRankRows <= 0 || c.Source != v.Source || c.SourceID != v.SourceID {
				return fmt.Errorf("invalid pending archive candidate")
			}
			mapping.Candidates = append(mapping.Candidates, c)
			stored = append(stored, v)
		}
		return rows.Err()
	})
	if err != nil {
		return out, err
	}
	out.MainSHA256 = mapping.DatabaseSHA256
	reviews, err := reviewCandidates(ctx, mainPath, mapping)
	if err != nil {
		return out, err
	}
	a, err := json.Marshal(reviews)
	if err != nil {
		return out, err
	}
	b, err := json.Marshal(stored)
	if err != nil || string(a) != string(b) {
		return out, fmt.Errorf("pending candidate review differs from original source")
	}
	err = inspect(ctx, mainPath, func(db *sql.DB, hash string, _ int64) error {
		if hash != out.MainSHA256 {
			return fmt.Errorf("main snapshot changed")
		}
		for _, candidate := range reviews {
			item := PendingIdentityEvidence{Source: candidate.Source, SourceID: candidate.SourceID, State: candidate.State}
			for _, rank := range candidate.Ranks {
				v := PendingRankEvidence{ReviewRank: rank}
				err := db.QueryRowContext(ctx, `SELECT c.source,c.kind,c.time_range,c.pages,c.page_size,c.first_total,c.last_total,c.saved_count,c.duplicate_count,
 (SELECT top_n FROM ranking_publications WHERE run_id=c.id),(SELECT deep_n FROM ranking_publications WHERE run_id=c.id)
FROM collection_runs c WHERE c.id=?`, rank.RunID).Scan(&v.Source, &v.Kind, &v.RunScope, &v.Pages, &v.PageSize, &v.FirstTotal, &v.LastTotal, &v.Saved, &v.Duplicates, &v.PublishedTop, &v.PublishedDeep)
				if err != nil && err != sql.ErrNoRows {
					return err
				}
				err = db.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT source_id),count(DISTINCT rank_number),min(rank_number),max(rank_number),
 coalesce(sum(CASE WHEN json_valid(raw_json) THEN CASE WHEN CAST(json_extract(raw_json,'$.leadPortfolioId') AS TEXT)=source_id THEN 1 ELSE 0 END ELSE 0 END),0)
FROM trader_snapshots WHERE run_id=? AND source=?`, rank.RunID, candidate.Source).Scan(&v.Rows, &v.UniqueIDs, &v.UniqueRanks, &v.MinRank, &v.MaxRank, &v.RawIDMatchesCount)
				if err != nil {
					return err
				}
				var raw []byte
				if err := db.QueryRowContext(ctx, "SELECT raw_json FROM trader_snapshots WHERE run_id=? AND source=? AND source_id=? AND rank_number=?", rank.RunID, candidate.Source, candidate.SourceID, rank.Rank).Scan(&raw); err != nil {
					return err
				}
				v.RawSHA256 = archiveHash(raw)
				item.Ranks = append(item.Ranks, v)
			}
			out.Candidates = append(out.Candidates, item)
		}
		return nil
	})
	return out, err
}
