package traderresearch

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/pipeline"
)

// This is a temporary in-process research adapter to the pinned M03 branch,
// not a public M00 contract or a reader of private JSON report files.
type Report struct {
	Version, Publication, Digest, Status   string
	M03PositionVerdict, M03FollowerVerdict string
	M03PositionVersion, M03FollowerVersion string
	ReferenceUTC                           time.Time
	DecisionEligible, RealAcceptance       bool
	Profiles                               []Profile
	Batches                                []BatchSummary
	Daily                                  []Selection
	Coverage                               map[string]int64
	PositionCounts, FollowerCounts         map[string]int
}
type BatchSummary struct {
	Trader, ID, Kind, Exclusion string
	ObservedUTC                 time.Time
	Expected                    int
	Stats                       CopierStats
}

func amount(v pipeline.Value) Amount       { return known(v.Amount, v.Unit) }
func instant(t domain.Timestamp) time.Time { x, _ := t.Time(); return x }
func lifecycle(symbol, market, contract, side string, open time.Time) string {
	if symbol == "" || side == "" || open.IsZero() {
		return ""
	}
	return strings.Join([]string{symbol, market, contract, side, open.UTC().Format(time.RFC3339Nano)}, "\x00")
}
func closeSamples(s pipeline.PositionStudy) []Close {
	var out []Close
	for _, w := range s.Windows {
		if w.History == nil || instant(w.Closed).IsZero() {
			continue
		}
		o, c := instant(w.Opened), instant(w.Closed)
		side := strings.ToUpper(w.Direction)
		ambiguous := w.Status == "ambiguous_history" || o.IsZero() || c.Before(o) || strings.EqualFold(w.ReportedStatus, "OPEN") || strings.EqualFold(w.ReportedStatus, "OPENING")
		out = append(out, Close{Trader: TraderKey{"binance_copy", w.Trader}, ID: w.PositionRecord, Lifecycle: lifecycle(w.Symbol, w.Market, w.Contract, side, o), Symbol: w.Symbol, Side: side, Opened: o, Closed: c, PnL: amount(w.History.ClosingPnL), Ambiguous: ambiguous})
	}
	for _, w := range s.RadarHistory {
		if w.Facts == nil || instant(w.Closed).IsZero() {
			continue
		}
		o, c := instant(w.Opened), instant(w.Closed)
		side := strings.ToUpper(w.Side)
		out = append(out, Close{Trader: TraderKey{"911quant", w.Trader}, ID: w.Record, Lifecycle: lifecycle(w.Symbol, "", "", side, o), Symbol: w.Symbol, Side: side, Opened: o, Closed: c, PnL: amount(w.Facts.ClosingPnL), Ambiguous: o.IsZero() || c.Before(o) || w.Complete == nil || !*w.Complete})
	}
	return out
}
func behaviors(p map[TraderKey]*Profile, s pipeline.PositionStudy, ref time.Time) error {
	type action struct {
		key  TraderKey
		name string
	}
	orders := map[string]action{}
	save := func(k TraderKey, id, name string) error {
		if id == "" || k.ID == "" {
			return fmt.Errorf("invalid action record")
		}
		if old, ok := orders[id]; ok {
			if old.key != k {
				return fmt.Errorf("order identity conflict")
			}
			if name == "" {
				return nil
			}
			if old.name != "" && old.name != name {
				name = "conflict"
			}
		}
		orders[id] = action{k, name}
		return nil
	}
	for _, w := range s.Windows {
		k := TraderKey{"binance_copy", w.Trader}
		for _, r := range w.Orders {
			if t := instant(r.OrderTime); t.IsZero() || t.After(ref) {
				continue
			}
			name := ""
			if r.Candidate != nil && r.Candidate.Quality == domain.QualityKnown {
				name = r.Candidate.Action
			}
			if e := save(k, r.Record, name); e != nil {
				return e
			}
		}
	}
	for _, w := range s.NetOrders {
		k := TraderKey{"binance_copy", w.Trader}
		for _, r := range w.Changes {
			if t := instant(r.OrderTime); t.IsZero() || t.After(ref) {
				continue
			}
			if e := save(k, r.Record, ""); e != nil {
				return e
			}
		}
		for _, m := range w.Matched {
			for _, r := range m.Orders {
				if t := instant(r.OrderTime); t.IsZero() || t.After(ref) {
					continue
				}
				if r.Candidate != nil && r.Candidate.Quality == domain.QualityKnown {
					if e := save(k, r.Record, r.Candidate.Action); e != nil {
						return e
					}
				}
			}
		}
		for _, r := range w.Tail {
			if t := instant(r.Placed); t.IsZero() || t.After(ref) {
				continue
			}
			if r.Quality == domain.QualityKnown {
				if e := save(k, r.Record, r.Action); e != nil {
					return e
				}
			}
		}
	}
	for _, r := range s.Radar {
		if t := instant(r.SourceTime); t.IsZero() || t.After(ref) {
			continue
		}
		if e := save(TraderKey{"911quant", r.Trader}, r.Record, r.Candidate); e != nil {
			return e
		}
	}
	for id, v := range orders {
		x := ensure(p, v.key)
		x.OrderOrEventVersions++
		x.ActionRecordIDs = append(x.ActionRecordIDs, id)
		switch v.name {
		case "open", "add", "reduce", "close", "reverse", "unchanged":
			x.ActionCandidates[v.name]++
		default:
			x.UnclassifiedActions++
		}
	}
	return nil
}
func convertRanks(f pipeline.FollowStudy) ([]Ranking, error) {
	type group struct {
		r     Ranking
		ranks map[int]string
	}
	grouped := map[string]*group{}
	for _, p := range f.Projects {
		g := grouped[p.Ranking]
		if g == nil {
			g = &group{Ranking{ID: p.Ranking, Scope: RankingScope, Timing: Timing{Observed: p.ObservedUTC}, Complete: true}, map[int]string{}}
			grouped[p.Ranking] = g
		}
		if p.Rank < 1 || p.Rank > 100 || !g.r.Observed.Equal(p.ObservedUTC) || g.ranks[p.Rank] != "" {
			return nil, fmt.Errorf("invalid M03 ranking row")
		}
		g.ranks[p.Rank] = p.Trader
	}
	var result []Ranking
	for _, g := range grouped {
		for i := 1; i <= 100; i++ {
			g.r.IDs = append(g.r.IDs, g.ranks[i])
			if g.ranks[i] == "" {
				g.r.Complete = false
			}
		}
		result = append(result, g.r)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Observed.Equal(result[j].Observed) {
			return result[i].ID < result[j].ID
		}
		return result[i].Observed.Before(result[j].Observed)
	})
	return result, nil
}
func convertBatches(f pipeline.FollowStudy) []Batch {
	var result []Batch
	for _, b := range f.Batches {
		x := Batch{Trader: b.Trader, ID: b.Job, Kind: "full", Timing: Timing{Observed: b.FinishedUTC}, Complete: b.State == "complete" && b.Collected == len(b.Rows), Expected: b.Expected, Problems: b.Problems}
		for _, r := range b.Rows {
			x.Rows = append(x.Rows, Copier{ID: r.Portfolio, Record: r.Record, Observed: r.ObservedUTC, Created: instant(r.Created), PnL: amount(r.PnL), Margin: amount(r.Margin), ROI: amount(r.ROI).Value})
		}
		result = append(result, x)
	}
	return result
}

// Run uses independently checked frozen publications and a matching runtime
// snapshot directly through M03's Go API. It NEVER converts observed time
// into available time and NEVER claims the M03 business review has passed.
func Run(ctx context.Context, path, backup string, reference time.Time, progress io.Writer) (Report, error) {
	var r Report
	if reference.IsZero() {
		return r, fmt.Errorf("reference time required")
	}
	f, s, v, e := pipeline.FullReview(ctx, path, backup, MinFull, progress)
	if e != nil {
		return r, e
	}
	if s.StudyVersion != "m03-position-5" || v.StudyVersion != s.StudyVersion || f.Summary.Version != "copier-basic-1" || !v.ExistingPairMatched || v.Digest == "" || v.Publication == "" || v.Digest != s.Digest || v.Publication != s.Publication || v.Digest != f.Summary.Digest || v.Publication != f.Summary.Publication || v.DecisionEligible || s.DecisionEligible || f.Summary.DecisionEligible {
		return r, fmt.Errorf("unsupported or inconsistent M03 handoff")
	}
	r = Report{Version: Version, Publication: v.Publication, Digest: v.Digest, Status: "M03_DATA_REVIEW_REQUIRED", ReferenceUTC: reference.UTC(), M03PositionVerdict: v.Verdict, M03FollowerVerdict: f.Summary.Verdict, M03PositionVersion: s.StudyVersion, M03FollowerVersion: f.Summary.Version, Coverage: s.Coverage, PositionCounts: s.Counts, FollowerCounts: f.Summary.Counts}
	p, e := Profiles(closeSamples(s), reference)
	if e != nil {
		return r, e
	}
	if e = behaviors(p, s, reference); e != nil {
		return r, e
	}
	ranks, e := convertRanks(f)
	if e != nil {
		return r, e
	}
	batches := convertBatches(f)
	// Source reported MDD/ROI are never presented as recomputed account metrics.
	latest := map[string]pipeline.ProjectPoint{}
	ties := map[string]bool{}
	for _, x := range f.Projects {
		if x.ObservedUTC.After(reference) {
			continue
		}
		old := latest[x.Trader]
		if x.ObservedUTC.After(old.ObservedUTC) {
			latest[x.Trader] = x
			ties[x.Trader] = false
		} else if x.ObservedUTC.Equal(old.ObservedUTC) && x.Ranking != old.Ranking {
			ties[x.Trader] = true
		}
	}
	for id, x := range latest {
		y := ensure(p, TraderKey{"binance_copy", id})
		if ties[id] {
			continue
		}
		y.ReportedRank = strconv.Itoa(x.Rank)
		y.RankingRecord = x.Record
		y.RankObservedUTC = x.ObservedUTC
		y.ReportedROI = amount(x.Metrics["reported_roi"])
		y.ReportedMDD = amount(x.Metrics["reported_mdd"])
		y.ReportedWinRate = amount(x.Metrics["reported_win_rate"])
		y.ReportedRankingPnL = amount(x.Metrics["reported_pnl"])
	}
	for _, b := range batches {
		if b.Observed.After(reference) {
			continue
		}
		stats, why, e := describe(b)
		if e != nil {
			return r, e
		}
		r.Batches = append(r.Batches, BatchSummary{b.Trader, b.ID, b.Kind, why, b.Observed, b.Expected, stats})
	}
	for _, x := range p {
		sort.Strings(x.ActionRecordIDs)
		r.Profiles = append(r.Profiles, *x)
	}
	sort.Slice(r.Profiles, func(i, j int) bool {
		a, b := r.Profiles[i].Trader, r.Profiles[j].Trader
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		return a.ID < b.ID
	})
	sort.Slice(r.Batches, func(i, j int) bool {
		a, b := r.Batches[i], r.Batches[j]
		if a.ObservedUTC.Equal(b.ObservedUTC) {
			return a.ID < b.ID
		}
		return a.ObservedUTC.Before(b.ObservedUTC)
	})
	days := map[time.Time]bool{}
	for _, x := range ranks {
		if !x.Observed.IsZero() {
			days[x.Observed.UTC().Truncate(24*time.Hour).Add(24*time.Hour)] = true
		}
	}
	for _, x := range batches {
		if !x.Observed.IsZero() {
			days[x.Observed.UTC().Truncate(24*time.Hour).Add(24*time.Hour)] = true
		}
	}
	var ordered []time.Time
	for d := range days {
		if !d.After(reference) {
			ordered = append(ordered, d)
		}
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Before(ordered[j]) })
	for _, d := range ordered {
		sel, e := SelectDay(d, ranks, batches, true)
		if e != nil {
			return r, e
		}
		r.Daily = append(r.Daily, sel)
	}
	return r, nil
}
