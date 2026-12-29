package pipeline

import (
	"context"
	"fmt"
	"io"
	"sort"
)

// ReviewPositionStudy validates both prior publications and runs the new
// independent retrospective computation once. It never calls Build or Accept.
type PositionReview struct {
	StudyVersion, Publication, Digest     string
	ExistingPairMatched, DecisionEligible bool
	Counts                                map[string]int
	Coverage                              map[string]int64
	Blockers                              []string
	Verdict                               string
}

func ReviewPositionStudy(ctx context.Context, path string) (PositionStudy, PositionReview, error) {
	var v PositionReview
	prior, e := Inspect(ctx, path+".recheck.db")
	if e != nil {
		return PositionStudy{}, v, fmt.Errorf("check existing independent result: %w", e)
	}
	s, e := EstimatePositions(ctx, path)
	if e != nil {
		return s, v, e
	}
	return checkPositionPair(s, prior)
}

func checkPositionPair(s PositionStudy, prior Report) (PositionStudy, PositionReview, error) {
	var v PositionReview
	var e error
	if prior.Publication != s.Publication || prior.Digest != s.Digest || s.DecisionEligible {
		return s, v, fmt.Errorf("inconsistent publication pair or decision mode")
	}
	v = PositionReview{StudyVersion: s.StudyVersion, Publication: s.Publication, Digest: s.Digest, ExistingPairMatched: true, Counts: s.Counts, Coverage: s.Coverage, Blockers: []string{}, Verdict: "DATA_REVIEW_REQUIRED"}
	n := s.Counts
	if e = s.reconcileOrders(prior.Counts["order"]); e != nil {
		return s, v, e
	}
	if int64(len(s.Radar)) != prior.Counts["event"] {
		return s, v, fmt.Errorf("event accounting mismatch")
	}
	if n["binance_reported_duration"] == 0 {
		v.Blockers = append(v.Blockers, "no_reported_lifetime")
	}
	if n["binance_matched_duration"]+n["net_check_historical_flat_candidate"] == 0 {
		v.Blockers = append(v.Blockers, "no_matched_full_cycle")
	}
	if n["last_flat_estimate"]+n["last_nonzero_estimate"]+n["net_last_flat"]+n["net_last_long"]+n["net_last_short"] == 0 {
		v.Blockers = append(v.Blockers, "no_anchored_last_quantity")
	}
	if n["radar_open"]+n["radar_add"]+n["radar_reduce"]+n["radar_close"] == 0 {
		v.Blockers = append(v.Blockers, "no_radar_transition")
	}
	if len(v.Blockers) > 0 {
		sort.Strings(v.Blockers)
		v.Verdict = "INSUFFICIENT_SAMPLE"
	}
	return s, v, nil
}

// FullReview pins the primary read-only handle for both studies and verifies
// its business digest once. The independent publication is checked separately.
func FullReview(ctx context.Context, path, backup string, minSamples int, progress io.Writer) (FollowStudy, PositionStudy, PositionReview, error) {
	var f FollowStudy
	var s PositionStudy
	var v PositionReview
	var verified Report
	db, e := openResearch(ctx, path)
	if e != nil {
		return f, s, v, e
	}
	defer db.Close()
	stageLog(progress, "1/3 verify frozen runtime, publication and copier batches")
	f, e = reviewFollowersDB(ctx, db, backup, minSamples, &verified)
	if e != nil {
		return f, s, v, e
	}
	stageLog(progress, "2/3 verify independent database and reconcile positions")
	prior, e := Inspect(ctx, path+".recheck.db")
	if e != nil {
		return f, s, v, e
	}
	s, e = estimateDB(ctx, db, verified)
	if e != nil {
		return f, s, v, e
	}
	s, v, e = checkPositionPair(s, prior)
	return f, s, v, e
}
