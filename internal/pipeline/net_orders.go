package pipeline

import (
	"sort"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// BOTH is signed inventory. Never apply a hedge-side lower bound or
// manufacture an initial zero. Matched closed cycles are separate evidence.
type NetSeries struct {
	Trader, Symbol, Market, Contract, Unit, Status string
	Changes                                        []OrderChange
	SignedChange                                   domain.Decimal
	Matched                                        []OrderWindow
}

func (s *PositionStudy) netSeries(k positionKey, groups map[positionKey]*positionSeries) {
	rows := groups[k].orders
	sort.SliceStable(rows, func(i, j int) bool { return instant(rows[i].EventTime).Before(instant(rows[j].EventTime)) })
	w := estimateWindow(k, rows, nil, false)
	x := NetSeries{Trader: k.trader, Symbol: k.symbol, Market: k.market, Contract: k.contract, Unit: w.Unit, Status: w.Status, SignedChange: w.NetChange, Changes: w.Orders}
	for i, r := range rows {
		x.Changes[i].Direction = string(r.Side)
	}
	defer func() { s.NetOrders = append(s.NetOrders, x); s.Counts["net_"+x.Status]++ }()
	if !w.NetChange.Known() {
		return
	}
	var ps []Record
	for _, side := range []string{"LONG", "SHORT"} {
		h := k
		h.side = side
		if g := groups[h]; g != nil {
			if g.invalid || len(g.orders) > 0 {
				x.Status = "mixed_or_invalid_history"
				return
			}
			ps = append(ps, g.positions...)
		}
	}
	sort.SliceStable(ps, func(i, j int) bool { return instant(ps[i].OpenTime).Before(instant(ps[j].OpenTime)) })
	var previousEnd time.Time
	for i, p := range ps {
		if i > 0 {
			end := instant(ps[i-1].CloseTime)
			if end.IsZero() {
				s.Counts["net_unresolved_previous"]++
				break
			}
			if end.After(previousEnd) {
				previousEnd = end
			}
		}
		a, z := instant(p.OpenTime), instant(p.CloseTime)
		if !z.After(a) || strings.HasPrefix(strings.ToUpper(p.SourceStatus), "OPEN") {
			continue
		}
		if !previousEnd.Before(a) || i+1 < len(ps) && !instant(ps[i+1].OpenTime).After(z) {
			s.Counts["net_overlapping_history"]++
			continue
		}
		lo := sort.Search(len(rows), func(i int) bool { return !instant(rows[i].SourceTime).Before(a) })
		hi := sort.Search(len(rows), func(i int) bool { return instant(rows[i].EventTime).After(z) })
		if hi-lo < 2 || instant(p.SourceTime).Before(instant(rows[hi-1].SourceTime)) || !qty(p, "closed_qty").Known() || !qty(p, "max_qty").Known() {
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
		if match.Status == "historical_flat_candidate" {
			x.Matched = append(x.Matched, match)
			for _, v := range match.Orders {
				s.Counts["net_action_"+v.Candidate.Action+"_"+h.side]++
			}
		}
	}
}
