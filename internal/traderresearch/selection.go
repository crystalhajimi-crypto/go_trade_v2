package traderresearch

import (
	"fmt"
	"sort"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const (
	ScreenLimit  = 30
	TopLimit     = 10
	MinFull      = 30
	RankingScope = "binance_copy/90D/PNL/DESC/PUBLIC/top1000"
)

// Timing remains distinct from availability. Retrospective observed-time
// diagnostics may never be consumed as a historically actionable result.
type Timing struct{ Observed, Available time.Time }

func (t Timing) by(cut time.Time, retrospective bool) bool {
	if t.Observed.IsZero() || !t.Observed.Before(cut) {
		return false
	}
	if retrospective && t.Available.IsZero() {
		return true
	}
	return !t.Available.IsZero() && !t.Available.Before(t.Observed) && t.Available.Before(cut)
}

type Ranking struct {
	ID, Scope string
	Timing
	Complete bool
	IDs      []string // exact top 100 in rank order
}
type Copier struct {
	ID, Record        string
	Observed, Created time.Time
	PnL, Margin       Amount
	ROI               domain.Decimal // source-reported scale, never converted to percent
}
type SortPage struct {
	Sort string // duration, margin, pnl, roi + /asc or /desc
	Rows []Copier
}
type Batch struct {
	Trader, ID, Kind string // full or sample
	Timing                  // Observed = collection finish, not data availability
	Complete         bool
	Expected         int        // full population from source; not sample size
	Rows             []Copier   // full only
	Pages            []SortPage // sample only, one first page per sort
	Problems         []string
}
type CopierStats struct {
	ExpectedPopulation, SortPages int

	Kind                                                               string
	N, Positive, Negative, Flat, UnknownPnL, ROIValid, UnknownCurrency int
	PositiveShare, MedianROI                                           domain.Decimal
	Totals                                                             map[string]domain.Decimal
	AgeGroups, MarginGroups                                            map[string]CopierGroup
}
type CopierGroup struct {
	N, Positive, Negative, Flat, UnknownPnL, ROIValid int
	PositiveShare, MedianROI                          domain.Decimal
}

func aggregate(rows []Copier) (CopierGroup, error) {
	g := CopierGroup{N: len(rows)}
	var rs []domain.Decimal
	for _, r := range rows {
		if r.PnL.Value.Known() {
			switch cmp(r.PnL.Value, zero()) {
			case 1:
				g.Positive++
			case -1:
				g.Negative++
			default:
				g.Flat++
			}
		} else {
			g.UnknownPnL++
		}
		if r.ROI.Known() {
			rs = append(rs, r.ROI)
		}
	}
	g.PositiveShare = ratio(g.Positive, g.N-g.UnknownPnL)
	sort.Slice(rs, func(i, j int) bool { return cmp(rs[i], rs[j]) < 0 })
	g.ROIValid = len(rs)
	if n := len(rs); n > 0 {
		g.MedianROI = rs[n/2]
		if n%2 == 0 {
			s, e := rs[n/2-1].Add(rs[n/2])
			if e != nil {
				return g, e
			}
			g.MedianROI, e = s.Quo(num(2), 16)
			if e != nil {
				return g, e
			}
		}
	}
	return g, nil
}
func describe(b Batch) (CopierStats, string, error) {
	s := CopierStats{ExpectedPopulation: b.Expected, SortPages: len(b.Pages), Kind: b.Kind, Totals: map[string]domain.Decimal{}, AgeGroups: map[string]CopierGroup{}, MarginGroups: map[string]CopierGroup{}}
	if !b.Complete || len(b.Problems) > 0 {
		return s, "incomplete_or_unverified_batch", nil
	}
	if b.ID == "" || b.Trader == "" || b.Observed.IsZero() {
		return s, "invalid_batch_identity", nil
	}
	rows := map[string]Copier{}
	validate := func(r Copier) bool {
		return r.ID != "" && r.Record != "" && !r.Observed.IsZero() && !r.Observed.After(b.Observed)
	}
	switch b.Kind {
	case "full":
		if b.Expected < 0 || b.Expected != len(b.Rows) || len(b.Pages) > 0 {
			return s, "full_count_mismatch", nil
		}
		for _, r := range b.Rows {
			if !validate(r) || rows[r.ID].ID != "" {
				return s, "duplicate_or_invalid_full_row", nil
			}
			rows[r.ID] = r
		}
	case "sample":
		if len(b.Rows) > 0 || len(b.Pages) != 8 || b.Expected <= 0 {
			return s, "eight_pages_required", nil
		}
		valid := map[string]bool{}
		for _, k := range []string{"duration", "margin", "pnl", "roi"} {
			valid[k+"/asc"] = true
			valid[k+"/desc"] = true
		}
		for _, p := range b.Pages {
			if !valid[p.Sort] || len(p.Rows) != min(30, b.Expected) {
				return s, "invalid_sample_page", nil
			}
			delete(valid, p.Sort)
			seen := map[string]bool{}
			for _, r := range p.Rows {
				if !validate(r) || seen[r.ID] {
					return s, "invalid_sample_row", nil
				}
				seen[r.ID] = true
				// Same portfolio across opposite sorts is expected; any
				// inconsistent metrics invalidate the sample, not a best value.
				if old, ok := rows[r.ID]; ok {
					if old.PnL != r.PnL || old.Margin != r.Margin || old.ROI != r.ROI || !old.Created.Equal(r.Created) {
						return s, "sample_revision_conflict", nil
					}
					if old.Observed.After(r.Observed) {
						continue
					}
				}
				rows[r.ID] = r
			}
		}
		if len(rows) > b.Expected {
			return s, "sample_exceeds_population", nil
		}
	default:
		return s, "unsupported_batch_kind", nil
	}
	items := make([]Copier, 0, len(rows))
	age, margin := map[string][]Copier{}, map[string][]Copier{}
	for _, r := range rows {
		items = append(items, r)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	for _, r := range items {
		a := "unknown"
		if !r.Created.IsZero() && !r.Created.After(r.Observed) {
			d := r.Observed.Sub(r.Created) / (24 * time.Hour)
			a = "180d_plus"
			for _, v := range []struct {
				n time.Duration
				k string
			}{{1, "lt_1d"}, {7, "1_7d"}, {30, "7_30d"}, {90, "30_90d"}, {180, "90_180d"}} {
				if d < v.n {
					a = v.k
					break
				}
			}
		}
		age[a] = append(age[a], r)
		m := "unknown"
		if r.Margin.Unit != "" && r.Margin.Value.Known() && cmp(r.Margin.Value, zero()) >= 0 {
			m = r.Margin.Unit + "/10000_plus"
			for _, v := range []struct {
				n int
				k string
			}{{100, "lt_100"}, {1000, "100_1000"}, {10000, "1000_10000"}} {
				if cmp(r.Margin.Value, num(v.n)) < 0 {
					m = r.Margin.Unit + "/" + v.k
					break
				}
			}
		}
		margin[m] = append(margin[m], r)
		if r.PnL.Value.Known() {
			if r.PnL.Unit == "" {
				s.UnknownCurrency++
			} else if b.Kind == "full" {
				v, e := add(s.Totals[r.PnL.Unit], r.PnL.Value)
				if e != nil {
					return s, "", e
				}
				s.Totals[r.PnL.Unit] = v
			}
		}
	}
	g, e := aggregate(items)
	if e != nil {
		return s, "", e
	}
	s.N, s.Positive, s.Negative, s.Flat, s.UnknownPnL, s.ROIValid = g.N, g.Positive, g.Negative, g.Flat, g.UnknownPnL, g.ROIValid
	s.PositiveShare, s.MedianROI = g.PositiveShare, g.MedianROI
	for k, x := range age {
		v, e := aggregate(x)
		if e != nil {
			return s, "", e
		}
		s.AgeGroups[k] = v
	}
	for k, x := range margin {
		v, e := aggregate(x)
		if e != nil {
			return s, "", e
		}
		s.MarginGroups[k] = v
	}
	return s, "", nil
}

type Pick struct {
	Trader, Batch string
	Rank          int
	Stats         CopierStats
}
type Selection struct {
	Rule, Ranking, Status, Mode string
	CutoffUTC                   time.Time
	Top100                      int
	Screened, Top10             []Pick
	Excluded                    map[string]string
	FullExcluded                map[string]string
	DecisionEligible            bool // always false until M00/M03 approval and contract
}
type latestBatch struct {
	batch Batch
	tied  bool
}

// SelectDay only has fixed, predeclared rules. No fitted weights, future
// outcomes, or forced minimum count. Full and sampled distributions never
// masquerade as each other. A newer bad refresh blocks fallback within kind.
func SelectDay(cut time.Time, rankings []Ranking, batches []Batch, retrospective bool) (Selection, error) {
	d := Selection{Rule: "m04-screen-1", Status: "missing_ranking", Mode: "available_time_preview", CutoffUTC: cut.UTC(), Screened: []Pick{}, Top10: []Pick{}, Excluded: map[string]string{}, FullExcluded: map[string]string{}}
	if retrospective {
		d.Mode = "observed_time_retrospective"
	}
	if cut.IsZero() || !cut.Equal(cut.UTC().Truncate(24*time.Hour)) {
		return d, fmt.Errorf("UTC midnight cutoff required")
	}
	var rank Ranking
	tied := false
	for _, r := range rankings {
		if r.Scope != RankingScope || !r.Timing.by(cut, retrospective) {
			continue
		}
		if r.Observed.After(rank.Observed) {
			rank = r
			tied = false
		} else if r.Observed.Equal(rank.Observed) && r.ID != rank.ID {
			tied = true
		}
	}
	if rank.ID == "" {
		return d, nil
	}
	if tied || !rank.Complete || len(rank.IDs) != 100 || cut.Sub(rank.Observed) > 48*time.Hour {
		d.Status = "invalid_or_stale_ranking"
		return d, nil
	}
	seen := map[string]bool{}
	for _, id := range rank.IDs {
		if id == "" || seen[id] {
			d.Status = "invalid_ranking_identity"
			return d, nil
		}
		seen[id] = true
	}
	d.Ranking, d.Top100 = rank.ID, len(rank.IDs)
	latest := map[[2]string]latestBatch{}
	for _, b := range batches {
		if !seen[b.Trader] || !b.Timing.by(cut, retrospective) {
			continue
		}
		k := [2]string{b.Trader, b.Kind}
		old := latest[k]
		if b.Observed.After(old.batch.Observed) {
			latest[k] = latestBatch{batch: b}
		} else if b.Observed.Equal(old.batch.Observed) {
			old.tied = true
			latest[k] = old
		}
	}
	type candidate struct {
		pick Pick
		full *Pick
	}
	var screen []candidate
	for i, id := range rank.IDs {
		rankNum := i + 1
		process := func(kind string) (*Pick, string, error) {
			l, ok := latest[[2]string{id, kind}]
			if !ok {
				return nil, "no_" + kind + "_batch", nil
			}
			if l.tied {
				return nil, "ambiguous_" + kind + "_batch", nil
			}
			if cut.Sub(l.batch.Observed) > 24*time.Hour {
				return nil, "stale_" + kind + "_batch", nil
			}
			s, why, e := describe(l.batch)
			if e != nil || why != "" {
				return nil, why, e
			}
			return &Pick{id, l.batch.ID, rankNum, s}, "", nil
		}
		full, fw, e := process("full")
		if e != nil {
			return d, e
		}
		sample, sw, e := process("sample")
		if e != nil {
			return d, e
		}
		// Prioritize a valid complete cohort over a biased sorting sample;
		// otherwise first-screen using eight page union only.
		first := full
		if first == nil {
			first = sample
		}
		if first == nil {
			d.Excluded[id] = fw + ";" + sw
			continue
		}
		s := first.Stats
		if s.N == 0 || s.UnknownPnL != 0 || s.ROIValid != s.N || s.Positive*2 <= s.N || !s.MedianROI.Known() || cmp(s.MedianROI, zero()) <= 0 {
			d.Excluded[id] = "insufficient_or_nonpositive_screen_metrics"
			continue
		}
		screen = append(screen, candidate{*first, full})
		if full == nil {
			d.FullExcluded[id] = fw
		}
	}
	better := func(a, b Pick) bool {
		x, y := a.Stats, b.Stats
		// Compare exact proportions without float rounding.
		if n := int64(x.Positive)*int64(y.N) - int64(y.Positive)*int64(x.N); n != 0 {
			return n > 0
		}
		if n := cmp(x.MedianROI, y.MedianROI); n != 0 {
			return n > 0
		}
		if x.N != y.N {
			return x.N > y.N
		}
		return a.Rank < b.Rank
	}
	sort.Slice(screen, func(i, j int) bool {
		a, b := screen[i].pick, screen[j].pick
		if a.Stats.Kind != b.Stats.Kind {
			return a.Stats.Kind == "full"
		}
		return better(a, b)
	})
	for i, c := range screen {
		id := c.pick.Trader
		if i >= ScreenLimit {
			d.Excluded[id] = "screen_limit"
			delete(d.FullExcluded, id)
			continue
		}
		d.Screened = append(d.Screened, c.pick)
		if c.full == nil {
			continue
		}
		s := c.full.Stats
		if s.N < MinFull {
			d.FullExcluded[id] = "small_full_sample"
			continue
		}
		if s.UnknownPnL != 0 || s.ROIValid != s.N || s.Positive*2 <= s.N || !s.MedianROI.Known() || cmp(s.MedianROI, zero()) <= 0 {
			d.FullExcluded[id] = "full_metrics_fail"
			continue
		}
		d.Top10 = append(d.Top10, *c.full)
	}
	sort.Slice(d.Top10, func(i, j int) bool { return better(d.Top10[i], d.Top10[j]) })
	if len(d.Top10) > TopLimit {
		for _, p := range d.Top10[TopLimit:] {
			d.FullExcluded[p.Trader] = "top10_limit"
		}
		d.Top10 = d.Top10[:TopLimit]
	}
	d.Status = "research_candidates"
	if len(d.Top10) == 0 {
		d.Status = "insufficient_sample"
	}
	return d, nil
}
