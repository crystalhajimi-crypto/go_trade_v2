package pipeline

import (
	"sort"
	"strconv"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// Research-only. One row per copy portfolio within one collection job.
// Source creation is not proof of uninterrupted following.
type CopyRow struct {
	Portfolio, Record         string
	ObservedUTC, FirstSeenUTC time.Time
	Created                   domain.Timestamp
	AgeMS                     *int64
	Margin, PnL, ROI          Value
}
type CopyStats struct {
	N, Positive, Negative, Flat, Unknown, ROIValid int
	PositiveShare, MedianROI                       domain.Decimal
	Totals                                         map[string]domain.Decimal
	Unpriced                                       int
}
type CopyBatch struct {
	Sorts               map[string]CopyOrder
	Trader, Job, State  string
	FinishedUTC         time.Time
	Expected, Collected int
	Rows                []CopyRow
	Problems            []string
	Stats               CopyStats
	AgeGroups           map[string]CopyStats
	MarginGroups        map[string]CopyStats
}
type Pick struct {
	Trader, Job string
	Rank        int
	Stats       CopyStats
	LongTerm    CopyStats
}
type DailySelection struct {
	CutoffUTC        time.Time
	Ranking          string
	RankObservedUTC  time.Time
	Top100, Eligible int
	Excluded         map[string]int
	Top10            []Pick
}

func number(n int) domain.Decimal { d, _ := domain.ParseDecimal(strconv.Itoa(n)); return d }
func summarizeCopies(rows []CopyRow) (CopyStats, error) {
	s := CopyStats{N: len(rows), Totals: map[string]domain.Decimal{}}
	var rois []domain.Decimal
	for _, r := range rows {
		p := r.PnL.Amount.Value
		if v, e := sign(p); e != nil {
			s.Unknown++
		} else {
			switch {
			case v > 0:
				s.Positive++
			case v < 0:
				s.Negative++
			default:
				s.Flat++
			}
			if r.PnL.Unit == "" {
				s.Unpriced++
			} else {
				x, ok := s.Totals[r.PnL.Unit]
				if !ok {
					x = zero()
				}
				sum, e := x.Add(p)
				if e != nil {
					return s, e
				}
				s.Totals[r.PnL.Unit] = sum
			}
		}
		if x := r.ROI.Amount.Value; x.Known() {
			rois = append(rois, x)
		}
	}
	var err error
	if n := s.N - s.Unknown; n > 0 {
		s.PositiveShare, err = number(s.Positive).Quo(number(n), 12)
		if err != nil {
			return s, err
		}
	}
	sort.Slice(rois, func(i, j int) bool { v, _ := rois[i].Cmp(rois[j]); return v < 0 })
	s.ROIValid = len(rois)
	if n := len(rois); n > 0 {
		s.MedianROI = rois[n/2]
		if n%2 == 0 {
			sum, e := s.MedianROI.Add(rois[n/2-1])
			if e != nil {
				return s, e
			}
			s.MedianROI, err = sum.Quo(number(2), 16)
		}
	}
	return s, err
}
func (b *CopyBatch) finish() error {
	if b.State != "complete" {
		b.Problems = append(b.Problems, "incomplete")
	}
	if b.Expected != b.Collected || len(b.Rows) != b.Collected {
		b.Problems = append(b.Problems, "count_mismatch")
	}
	if b.FinishedUTC.IsZero() {
		b.Problems = append(b.Problems, "missing_finish")
	}
	seen := map[string]bool{}
	ages, balances := map[string][]CopyRow{}, map[string][]CopyRow{}
	for i := range b.Rows {
		r := &b.Rows[i]
		if seen[r.Portfolio] || r.Portfolio == "" {
			b.Problems = append(b.Problems, "duplicate_or_missing_id")
			return nil
		}
		seen[r.Portfolio] = true
		if r.ObservedUTC.IsZero() || r.ObservedUTC.After(b.FinishedUTC) {
			b.Problems = append(b.Problems, "invalid_observation")
			return nil
		}
		age := "unknown"
		if t := instant(r.Created); !t.IsZero() && !t.After(r.ObservedUTC) {
			ms := r.ObservedUTC.UnixMilli() - t.UnixMilli()
			r.AgeMS = &ms
			days := ms / 86400000
			age = "180+"
			for _, limit := range []int64{1, 7, 30, 90, 180} {
				if days < limit {
					age = "lt_" + strconv.FormatInt(limit, 10)
					break
				}
			}
			if days >= 30 {
				ages["long_term"] = append(ages["long_term"], *r)
			}
		}
		ages[age] = append(ages[age], *r)
		group := "unknown"
		if x := r.Margin.Amount.Value; x.Known() && r.Margin.Unit != "" {
			group = r.Margin.Unit + "/10000+"
			for _, limit := range []int{100, 1000, 10000} {
				if c, _ := x.Cmp(number(limit)); c < 0 {
					group = r.Margin.Unit + "/lt_" + strconv.Itoa(limit)
					break
				}
			}
		}
		balances[group] = append(balances[group], *r)
	}
	var e error
	if len(b.Problems) > 0 {
		return nil
	}
	b.Sorts = copyIndexes(b.Rows)
	b.Stats, e = summarizeCopies(b.Rows)
	if e != nil {
		return e
	}
	b.AgeGroups = map[string]CopyStats{}
	b.MarginGroups = map[string]CopyStats{}
	for k, g := range ages {
		if b.AgeGroups[k], e = summarizeCopies(g); e != nil {
			return e
		}
	}
	for k, g := range balances {
		if b.MarginGroups[k], e = summarizeCopies(g); e != nil {
			return e
		}
	}
	return nil
}

type rankSet struct {
	id  string
	at  time.Time
	ids []string
}

// At each UTC day boundary use only closed collection jobs strictly before it.
// A newer partial refresh blocks fallback to an older favorable cohort.
func selectDay(at time.Time, ranks []rankSet, jobs []CopyBatch, minSamples int) DailySelection {
	d := DailySelection{CutoffUTC: at, Excluded: map[string]int{}, Top10: []Pick{}}
	var rank rankSet
	for _, r := range ranks {
		if r.at.Before(at) && r.at.After(rank.at) {
			rank = r
		}
	}
	if len(rank.ids) != 100 || at.Sub(rank.at) > 48*time.Hour {
		d.Excluded["missing_or_stale_ranking"]++
		return d
	}
	d.Ranking, d.RankObservedUTC, d.Top100 = rank.id, rank.at, len(rank.ids)
	latest := map[string]*CopyBatch{}
	ties := map[string]bool{}
	for i := range jobs {
		j := &jobs[i]
		if !j.FinishedUTC.Before(at) || j.FinishedUTC.IsZero() {
			continue
		}
		old := latest[j.Trader]
		if old == nil || j.FinishedUTC.After(old.FinishedUTC) {
			latest[j.Trader] = j
			ties[j.Trader] = false
		} else if j.FinishedUTC.Equal(old.FinishedUTC) {
			ties[j.Trader] = true
		}
	}
	for i, id := range rank.ids {
		b := latest[id]
		switch {
		case b == nil:
			d.Excluded["no_batch"]++
		case ties[id]:
			d.Excluded["ambiguous_batch"]++
		case len(b.Problems) > 0:
			d.Excluded["unverified_batch"]++
		case at.Sub(b.FinishedUTC) > 24*time.Hour:
			d.Excluded["stale_batch"]++
		case b.Stats.N < minSamples:
			d.Excluded["small_sample"]++
		case b.Stats.Unknown != 0 || b.Stats.ROIValid != b.Stats.N:
			d.Excluded["missing_metrics"]++
		case b.Stats.Positive*2 <= b.Stats.N:
			d.Excluded["no_profitable_majority"]++
		default:
			if v, e := sign(b.Stats.MedianROI); e != nil || v <= 0 {
				d.Excluded["nonpositive_median"]++
				continue
			}
			d.Top10 = append(d.Top10, Pick{id, b.Job, i + 1, b.Stats, b.AgeGroups["long_term"]})
		}
	}
	sort.Slice(d.Top10, func(i, j int) bool {
		a, b := d.Top10[i], d.Top10[j]
		if n := a.Stats.Positive*b.Stats.N - b.Stats.Positive*a.Stats.N; n != 0 {
			return n > 0
		}
		if c, _ := a.Stats.MedianROI.Cmp(b.Stats.MedianROI); c != 0 {
			return c > 0
		}
		if a.Stats.N != b.Stats.N {
			return a.Stats.N > b.Stats.N
		}
		return a.Rank < b.Rank
	})
	d.Eligible = len(d.Top10)
	if d.Eligible > 10 {
		d.Top10 = d.Top10[:10]
	}
	return d
}

// Local ordering indexes reference portfolio IDs, never names. Unknown values
// are omitted. Each currency has its own index to avoid comparing unlike units.
type CopyOrder struct{ Ascending, Descending []string }

func copyIndexes(rows []CopyRow) map[string]CopyOrder {
	type item struct {
		id    string
		value domain.Decimal
	}
	series := map[string][]item{}
	for _, r := range rows {
		add := func(name string, x domain.Decimal) {
			if x.Known() {
				series[name] = append(series[name], item{r.Portfolio, x})
			}
		}
		if r.AgeMS != nil {
			v, _ := domain.ParseDecimal(strconv.FormatInt(*r.AgeMS, 10))
			add("age_ms", v)
		}
		if r.Margin.Unit != "" {
			add("margin/"+r.Margin.Unit, r.Margin.Amount.Value)
		}
		if r.PnL.Unit != "" {
			add("pnl/"+r.PnL.Unit, r.PnL.Amount.Value)
		}
		add("roi", r.ROI.Amount.Value)
	}
	out := map[string]CopyOrder{}
	for key, x := range series {
		var order CopyOrder
		for _, desc := range []bool{false, true} {
			sort.Slice(x, func(i, j int) bool {
				n, _ := x[i].value.Cmp(x[j].value)
				if n == 0 {
					return x[i].id < x[j].id
				}
				if desc {
					return n > 0
				}
				return n < 0
			})
			for _, v := range x {
				if desc {
					order.Descending = append(order.Descending, v.id)
				} else {
					order.Ascending = append(order.Ascending, v.id)
				}
			}
		}
		out[key] = order
	}
	return out
}
