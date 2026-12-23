package pipeline

import (
	"context"
	"fmt"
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
	if prior.Publication != s.Publication || prior.Digest != s.Digest || s.DecisionEligible {
		return s, v, fmt.Errorf("inconsistent publication pair or decision mode")
	}
	v = PositionReview{StudyVersion: s.StudyVersion, Publication: s.Publication, Digest: s.Digest, ExistingPairMatched: true, Counts: s.Counts, Coverage: s.Coverage, Blockers: []string{}, Verdict: "DATA_REVIEW_REQUIRED"}
	n := s.Counts
	total := n["unsupported_order"]
	for _, net := range s.NetOrders {
		total += len(net.Changes)
	}
	for _, w := range s.Windows {
		total += len(w.Orders)
	}
	if int64(total) != prior.Counts["order"] || int64(len(s.Radar)) != prior.Counts["event"] {
		return s, v, fmt.Errorf("unaccounted order or event records")
	}
	n["orders_accounted"] = total
	if n["binance_reported_duration"] == 0 {
		v.Blockers = append(v.Blockers, "no_reported_lifetime")
	}
	if n["binance_matched_duration"] == 0 {
		v.Blockers = append(v.Blockers, "no_matched_full_cycle")
	}
	if n["last_flat_estimate"]+n["last_nonzero_estimate"] == 0 {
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
