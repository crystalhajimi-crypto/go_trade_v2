package pipeline

import (
	"sort"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// BOTH is signed inventory. Never apply a hedge-side lower bound or
// manufacture an initial zero. Matched closed cycles are separate evidence.
type NetStep struct {
	Record          string
	Placed, Updated domain.Timestamp
	Behavior
	LinearAverage domain.Decimal
}

type NetSeries struct {
	LastLinearAverage                                        domain.Decimal
	LastRecord, AnchorRecord, LastStatus, LastDirection      string
	LastOrderUTC, LastUpdateUTC, FirstObservedUTC, AnchorUTC domain.Timestamp
	SignedLast                                               domain.Decimal
	Tail                                                     []NetStep
	Trader, Symbol, Market, Contract, Unit, Status           string
	Changes                                                  []OrderChange
	SignedChange                                             domain.Decimal
	Matched                                                  []OrderWindow
}

func (s *PositionStudy) netSeries(k positionKey, groups map[positionKey]*positionSeries) {
	rows := groups[k].orders
	sort.SliceStable(rows, func(i, j int) bool { return instant(rows[i].EventTime).Before(instant(rows[j].EventTime)) })
	w := estimateWindow(k, rows, nil, false)
	x := NetSeries{Trader: k.trader, Symbol: k.symbol, Market: k.market, Contract: k.contract, Unit: w.Unit, Status: w.Status, SignedChange: w.NetChange, Changes: w.Orders}
	for i, r := range rows {
		x.Changes[i].Direction = string(r.Side)
	}
	last := rows[len(rows)-1]
	x.LastRecord, x.LastOrderUTC, x.LastUpdateUTC = last.ID, last.EventTime, last.SourceTime
	x.LastStatus = "no_verified_close"
	defer func() {
		s.NetOrders = append(s.NetOrders, x)
		s.Counts["net_"+x.Status]++
		if x.SignedLast.Known() {
			s.Counts["net_last_"+x.LastDirection]++
		} else {
			s.Counts["net_last_unknown"]++
			s.Counts["net_unknown_"+x.LastStatus]++
		}
	}()
	if groups[k].invalid {
		x.LastStatus = "invalid_time"
		return
	}
	var ps []Record
	for _, side := range []string{"LONG", "SHORT"} {
		h := k
		h.side = side
		if g := groups[h]; g != nil {
			if g.invalid || len(g.orders) > 0 {
				x.Status = "mixed_or_invalid_history"
				x.LastStatus = x.Status
				return
			}
			ps = append(ps, g.positions...)
		}
	}
	// Placement times are ordered, update times need not be. Prefix maxima
	// preserve interval intersection even after earlier overlapping orders.
	ends := make([]time.Time, len(rows))
	for i, r := range rows {
		ends[i] = instant(r.SourceTime)
		if i > 0 && ends[i-1].After(ends[i]) {
			ends[i] = ends[i-1]
		}
	}
	lives := intervals(ps)
	for i, v := range lives {
		p, a, z := v.p, v.start, v.end
		if v.bad {
			s.Counts["net_overlapping_history"]++
			continue
		}
		if !z.After(a) {
			s.Counts["net_unresolved_previous"]++
			continue
		}
		lo := sort.Search(len(rows), func(i int) bool { return !ends[i].Before(a) })
		hi := sort.Search(len(rows), func(i int) bool { return instant(rows[i].EventTime).After(z) })
		if hi-lo < 2 || instant(p.SourceTime).Before(ends[hi-1]) || !qty(p, "closed_qty").Known() || !qty(p, "max_qty").Known() {
			continue
		}
		if i+1 < len(lives) && !ends[hi-1].Before(lives[i+1].start) || i > 0 && !instant(rows[lo].EventTime).After(lives[i-1].end) {
			s.Counts["net_crossing_order"]++
			continue
		}
		if p.Amounts["closed_qty"].Unit != rows[lo].Amounts["quantity"].Unit || p.Amounts["max_qty"].Unit != rows[lo].Amounts["quantity"].Unit {
			s.Counts["net_unit_conflict"]++
			continue
		}
		h := k
		h.side = strings.ToUpper(strings.TrimSpace(p.ReportedSide))
		segment := append([]Record(nil), rows[lo:hi]...)
		for j := range segment {
			segment[j].PositionSide = domain.PositionSide(h.side)
		}
		match := estimateWindow(h, segment, &p, false)
		s.Counts["net_check_"+match.Status]++
		if match.Status == "closing_not_covered" {
			s.gapMath("net_", h.side, segment, p)
			s.Counts["net_close_gap_"+match.BalanceCheck]++
		} else if match.BalanceCheck != "" {
			s.Counts["net_balance_"+match.BalanceCheck]++
		}
		if match.Status == "historical_flat_candidate" && (match.BalanceCheck == "unit_match" || match.BalanceCheck == "raw_match") {
			x.Matched = append(x.Matched, match)
			if i == len(lives)-1 {
				// Never carry a flat boundary through a later unresolved history.
				x.project(p, rows[hi-1], rows[hi:])
			}
			for _, v := range match.Orders {
				s.Counts["net_action_"+v.Candidate.Action+"_"+h.side]++
			}
		}
	}
}

// project replays signed fills from the independently matched last close.
// A complete tail remains an assumption, never a live position assertion.
func (x *NetSeries) project(p, last Record, tail []Record) {
	x.AnchorRecord, x.AnchorUTC = p.ID, p.CloseTime
	x.LastStatus = "unverified_tail"
	prev := instant(last.SourceTime)
	q := zero()
	var avg domain.Decimal
	var steps []NetStep
	for _, r := range tail {
		if r.PositionSide != domain.Both || r.Base != last.Base || r.Quote != last.Quote || r.Amounts["quantity"].Unit != last.Amounts["quantity"].Unit || !instant(r.EventTime).After(prev) || instant(r.SourceTime).Before(instant(r.EventTime)) {
			return
		}
		b, e := Reconstruct(q, qty(r, "quantity"), r.Side, domain.Both)
		if e != nil || b.Quality != domain.QualityKnown {
			return
		}
		q = b.After
		costStep := b
		// Linear cost uses unsigned size. A reversal opens only the residual.
		if b.Action == "reverse" {
			costStep.Action = "open"
		}
		if n, _ := sign(costStep.Before); n < 0 {
			costStep.Before, _ = zero().Sub(costStep.Before)
		}
		if n, _ := sign(costStep.After); n < 0 {
			costStep.After, _ = zero().Sub(costStep.After)
		}
		avg = nextAverage(avg, costStep, qty(r, "avg_price"))
		steps = append(steps, NetStep{r.ID, r.EventTime, r.SourceTime, b, avg})
		prev = instant(r.SourceTime)
	}
	x.Unit = last.Amounts["quantity"].Unit
	if strings.EqualFold(strings.TrimSpace(x.Unit), "executedQty_raw") {
		x.Unit = ""
	}
	x.SignedLast, x.Tail, x.LastLinearAverage = q, steps, avg
	x.LastStatus = "matched_close"
	if len(tail) > 0 {
		x.LastStatus = "after_matched_close"
	}
	switch v, _ := sign(q); v {
	case -1:
		x.LastDirection = "short"
	case 1:
		x.LastDirection = "long"
	default:
		x.LastDirection = "flat"
	}
}
