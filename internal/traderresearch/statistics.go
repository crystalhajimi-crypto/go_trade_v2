// Package traderresearch computes M04 product 1.0 research results. It neither
// acquires data nor authorizes collection, signals, or trading.
package traderresearch

import (
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const Version = "m04-basic-1"

type TraderKey struct{ Source, ID string }

type Amount struct {
	Value domain.Decimal
	Unit  string
}

func known(x domain.DecimalObservation, unit string) Amount {
	if x.Quality != domain.QualityKnown {
		return Amount{}
	}
	return Amount{x.Value, unit}
}
func num(n int) domain.Decimal    { d, _ := domain.ParseDecimal(strconv.Itoa(n)); return d }
func zero() domain.Decimal        { return num(0) }
func cmp(a, b domain.Decimal) int { v, _ := a.Cmp(b); return v }
func add(a, b domain.Decimal) (domain.Decimal, error) {
	if !a.Known() {
		a = zero()
	}
	return a.Add(b)
}
func ratio(a, b int) domain.Decimal {
	if b == 0 {
		return domain.Decimal{}
	}
	v, _ := num(a).Quo(num(b), 12)
	return v
}

// Close is a source-reported, not reconstructed, position lifecycle. Identity
// is scoped by source/account/symbol/side/open time, not by content revision.
type Close struct {
	Trader                      TraderKey
	ID, Lifecycle, Symbol, Side string
	Opened, Closed              time.Time
	PnL                         Amount
	Ambiguous                   bool
}

type ProfitStats struct {
	Known, Wins, Losses, Flat                                                                int
	WinRate, SumReportedPnL, GrossProfit, GrossLoss, ProfitFactor, Mean, ClosedCurveDrawdown domain.Decimal
	// ClosedCurveDrawdown is absolute loss from a cumulative closed-PnL peak,
	// not an account equity percentage. Unit absent => no amounts.
	Unit string
}

type WindowStats struct {
	Closed, UnknownPnL, UnknownUnit, Excluded int
	ByUnit                                    map[string]ProfitStats
}
type Profile struct {
	Trader                                                        TraderKey
	Windows                                                       map[string]WindowStats
	HoldingBuckets, BySymbol, BySide                              map[string]int
	ReportedClosed, AmbiguousClosed, UnknownDuration              int
	OrderOrEventVersions, UnclassifiedActions                     int
	ActionCandidates                                              map[string]int
	ClosedRecordIDs, ExcludedCloseRecordIDs, ActionRecordIDs      []string
	ReportedRank, RankingRecord                                   string
	ReportedROI, ReportedMDD, ReportedWinRate, ReportedRankingPnL Amount
	// No account equity/flow path accepted from the current M03 release.
	RankObservedUTC       time.Time
	AccountDrawdown       domain.Decimal
	AccountDrawdownReason string
}

func bucket(d time.Duration) string {
	switch {
	case d < 15*time.Minute:
		return "lt_15m"
	case d < 4*time.Hour:
		return "15m_4h"
	case d < 24*time.Hour:
		return "4h_24h"
	case d < 168*time.Hour:
		return "1d_7d"
	case d < 720*time.Hour:
		return "7d_30d"
	default:
		return "30d_plus"
	}
}
func durationBucket(a, b time.Time) string {
	// time.Sub saturates for dates hundreds of years apart, harmless for buckets.
	if a.IsZero() || b.IsZero() || b.Before(a) {
		return "unknown"
	}
	return bucket(b.Sub(a))
}

func profit(rows []Close, unit string) (ProfitStats, error) {
	s := ProfitStats{Unit: unit}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Closed.Equal(rows[j].Closed) {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Closed.Before(rows[j].Closed)
	})
	total, peak, dd, positive, negative := zero(), zero(), zero(), zero(), zero()
	for i := 0; i < len(rows); {
		// Simultaneous closes have no demonstrable order; evaluate the net
		// change at that timestamp, not a fabricated intra-time drawdown.
		j := i
		step := zero()
		for j < len(rows) && rows[j].Closed.Equal(rows[i].Closed) {
			v := rows[j].PnL.Value
			s.Known++
			var e error
			switch cmp(v, zero()) {
			case 1:
				s.Wins++
				if unit != "" {
					positive, e = positive.Add(v)
				}
			case -1:
				s.Losses++
				if unit != "" {
					negative, e = negative.Sub(v)
				}
			default:
				s.Flat++
			}
			if e != nil {
				return s, e
			}
			if unit != "" {
				step, e = step.Add(v)
				if e != nil {
					return s, e
				}
			}
			j++
		}
		if unit != "" {
			var e error
			total, e = total.Add(step)
			if e != nil {
				return s, e
			}
			if cmp(total, peak) > 0 {
				peak = total
			}
			diff, e := peak.Sub(total)
			if e != nil {
				return s, e
			}
			if cmp(diff, dd) > 0 {
				dd = diff
			}
		}
		i = j
	}
	s.WinRate = ratio(s.Wins, s.Known)
	if s.Known > 0 && unit != "" {
		s.SumReportedPnL, s.GrossProfit, s.GrossLoss, s.ClosedCurveDrawdown = total, positive, negative, dd
		var e error
		s.Mean, e = total.Quo(num(s.Known), 16)
		if e != nil {
			return s, e
		}
		if cmp(negative, zero()) > 0 {
			s.ProfitFactor, e = positive.Quo(negative, 16)
			if e != nil {
				return s, e
			}
		}
	}
	return s, nil
}

// Profiles reports the snapshot's retrospective findings. No historical
// decision features are produced. Unknown units get sign counts but no sums.
// Multiple distinct versions of a lifecycle are excluded rather than picked
// by highest PnL. Input versions must already be normalized by M03.
func Profiles(closes []Close, snapshot time.Time) (map[TraderKey]*Profile, error) {
	if snapshot.IsZero() {
		return nil, fmt.Errorf("snapshot time required")
	}
	out := map[TraderKey]*Profile{}
	type groupKey struct {
		Trader    TraderKey
		Lifecycle string
	}
	groups := map[groupKey][]Close{}
	seen := map[string]Close{}
	for _, r := range closes {
		if r.ID == "" || r.Trader.ID == "" || r.Trader.Source == "" {
			return nil, fmt.Errorf("missing identity")
		}
		if old, ok := seen[r.ID]; ok {
			if old != r {
				return nil, fmt.Errorf("conflicting record ID")
			}
			continue
		}
		seen[r.ID] = r
		if !r.Closed.IsZero() && r.Closed.After(snapshot) {
			continue
		}
		k := groupKey{r.Trader, r.Lifecycle}
		groups[k] = append(groups[k], r)
	}
	eligible := map[TraderKey][]Close{}
	for k, g := range groups {
		p := ensure(out, k.Trader)
		if len(g) != 1 || k.Lifecycle == "" || g[0].Ambiguous || g[0].Closed.IsZero() {
			p.AmbiguousClosed += len(g)
			for _, r := range g {
				p.ExcludedCloseRecordIDs = append(p.ExcludedCloseRecordIDs, r.ID)
			}
			continue
		}
		r := g[0]
		p.ReportedClosed++
		p.ClosedRecordIDs = append(p.ClosedRecordIDs, r.ID)
		if r.Symbol != "" {
			p.BySymbol[r.Symbol]++
		}
		if r.Side != "" {
			p.BySide[r.Side]++
		}
		b := durationBucket(r.Opened, r.Closed)
		p.HoldingBuckets[b]++
		if b == "unknown" {
			p.UnknownDuration++
		}
		eligible[k.Trader] = append(eligible[k.Trader], r)
	}
	for k, p := range out {
		sort.Strings(p.ClosedRecordIDs)
		sort.Strings(p.ExcludedCloseRecordIDs)
		for _, w := range []struct {
			name string
			days int
		}{{"all", 0}, {"7d", 7}, {"30d", 30}, {"90d", 90}} {
			s := WindowStats{ByUnit: map[string]ProfitStats{}}
			byUnit := map[string][]Close{}
			for _, r := range eligible[k] {
				if w.days > 0 && !r.Closed.After(snapshot.AddDate(0, 0, -w.days)) {
					continue
				}
				s.Closed++
				if !r.PnL.Value.Known() {
					s.UnknownPnL++
					continue
				}
				if r.PnL.Unit == "" {
					s.UnknownUnit++
				}
				byUnit[r.PnL.Unit] = append(byUnit[r.PnL.Unit], r)
			}
			// Exclusions without reliable date are not attributed to subwindows.
			if w.days == 0 {
				s.Excluded = p.AmbiguousClosed
			}
			for u, g := range byUnit {
				v, e := profit(g, u)
				if e != nil {
					return nil, e
				}
				s.ByUnit[u] = v
			}
			p.Windows[w.name] = s
		}
	}
	return out, nil
}
func ensure(m map[TraderKey]*Profile, k TraderKey) *Profile {
	if p := m[k]; p != nil {
		return p
	}
	p := &Profile{Trader: k, Windows: map[string]WindowStats{}, HoldingBuckets: map[string]int{}, BySymbol: map[string]int{}, BySide: map[string]int{}, ActionCandidates: map[string]int{}, AccountDrawdownReason: "no_verified_equity_and_cashflow_path"}
	m[k] = p
	return p
}
