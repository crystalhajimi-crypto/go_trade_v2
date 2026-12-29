package pipeline

import (
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"strings"
)

// Timing fields use source placement timestamps. They are not fill times,
// observation times, or decision times. Unknown intervals stay nil.
type CycleTiming struct {
	FirstOpen, FirstAdd, LastAdd, FirstReduction, FirstPeak, FinalClose domain.Timestamp
	HoldingMS, ToPeakMS, ToLastAddMS, ExitPhaseMS                       *int64
}
type HistoryFacts struct {
	DurationMS                                            *int64
	Entry, Exit, ClosedVolume, Peak, ClosingPnL, Leverage Value
}

func historyFacts(r Record) *HistoryFacts {
	pnl := r.Amounts["reported_closing_pnl"]
	if r.Kind == "history" {
		pnl = r.Amounts["realized_pnl"]
	}
	return &HistoryFacts{elapsed(r.OpenTime, r.CloseTime), r.Amounts["entry_price"], r.Amounts["exit_price"], r.Amounts["closed_qty"], r.Amounts["max_qty"], pnl, r.Amounts["leverage"]}
}
func elapsed(a, b domain.Timestamp) *int64 {
	x, y := instant(a), instant(b)
	if x.IsZero() || y.IsZero() || y.Before(x) {
		return nil
	}
	n := y.UnixMilli() - x.UnixMilli()
	return &n
}
func (c *Cycle) observe(i int, r Record, b Behavior, priorAvg domain.Decimal, peak bool) (domain.Decimal, *int64) {
	at := r.EventTime
	var gap *int64
	switch b.Action {
	case "open":
		c.FirstOpen = at
		c.EntryQuantity = b.Opened
	case "add":
		if instant(c.FirstAdd).IsZero() {
			c.FirstAdd = at
		}
		gap = elapsed(c.LastAdd, at)
		c.LastAdd = at
		c.ToLastAddMS = elapsed(c.FirstOpen, at)
	case "reduce":
		if instant(c.FirstReduction).IsZero() {
			c.FirstReduction = at
		}
		gap = elapsed(c.lastReduction, at)
		c.lastReduction = at
	case "close":
		c.FinalClose = at
		c.HoldingMS = elapsed(c.FirstOpen, at)
		c.ExitPhaseMS = elapsed(c.FirstReduction, at)
	}
	if peak {
		c.FirstPeak = at
		c.ToPeakMS = elapsed(c.FirstOpen, at)
	}
	if i == c.FirstStep-1 {
		c.LinearGross = zero()
	}
	if b.Closed == zero() {
		return domain.Decimal{}, gap
	}
	price := qty(r, "avg_price")
	var pnl domain.Decimal
	if s, e := sign(price); e == nil && s > 0 && priorAvg.Known() {
		diff, err := price.Sub(priorAvg)
		if r.PositionSide == domain.Short {
			diff, err = priorAvg.Sub(price)
		}
		if err == nil {
			pnl, _ = diff.Mul(b.Closed)
		}
	}
	// Linear price x raw quantity only. Excludes fees, funding, multipliers.
	c.LinearGross, _ = c.LinearGross.Add(pnl)
	return pnl, gap
}

// An ending position establishes flat immediately after its close, subject
// to complete order coverage thereafter. Never borrow an earlier series
// across a conflicting or overlapping history interval.
func tailAfterClose(k positionKey, g *positionSeries, windows []OrderWindow) *OrderLedger {
	if g.invalid || len(windows) < 2 {
		return nil
	}
	last, p := windows[len(windows)-1], windows[len(windows)-2]
	if last.Status != "relative_only" || len(last.Orders) == 0 || p.PositionRecord == "" || instant(p.Closed).IsZero() || !instant(p.Closed).After(instant(p.Opened)) || !instant(last.Orders[0].OrderTime).After(instant(p.Closed)) {
		return nil
	}
	switch p.Status {
	case "missing_orders", "opening_not_covered", "historical_flat_candidate", "closing_not_covered":
	default:
		return nil
	}
	if strings.EqualFold(p.ReportedStatus, "OPEN") || strings.EqualFold(p.ReportedStatus, "OPENING") {
		return nil
	}
	rows := g.orders[len(g.orders)-len(last.Orders):]
	if rows[0].ID != last.Orders[0].Record {
		return nil
	}
	sub := orderLedger(k, &positionSeries{orders: rows}, nil)
	if !sub.MinimumInitial.Known() {
		return nil
	}
	sub.Anchors = []FlatCheck{{Position: p.PositionRecord, Boundary: "prior_close", At: p.Closed, ImpliedInitial: zero()}}
	if sub.MinimumInitial != zero() {
		sub.Status = "prior_close_conflict"
		return &sub
	}
	sub.Status = "after_close_estimate"
	sub.AnchorInitial = zero()
	sub.AnchorFinal = sub.MinimumFinal
	sub.AnchoredCycles = sub.MinimumScenarioCycles
	for i := range sub.Steps {
		sub.Steps[i].Anchored = &sub.Steps[i].MinimumScenario
	}
	return &sub
}

// LastOrderEstimate is a projection at an observed order boundary only.
// MinimumFinal remains a conditional bound even when it happens to be zero.
type LastOrderEstimate struct {
	Trader, Symbol, Direction, Market, Contract, Unit, Method string
	LastRecord                                                string
	OrderTime, Updated, FirstObservedUTC                      domain.Timestamp
	MinimumFinal, Quantity, LinearAverage                     domain.Decimal
}

func lastOrder(l OrderLedger, tail *OrderLedger, windows []OrderWindow, rows []Record, observed map[string]domain.Timestamp) LastOrderEstimate {
	r := rows[len(rows)-1]
	x := LastOrderEstimate{Trader: l.Trader, Symbol: l.Symbol, Direction: l.Direction, Market: l.Market, Contract: l.Contract, Unit: l.Unit, Method: l.Status, LastRecord: r.ID, OrderTime: r.EventTime, Updated: r.SourceTime, FirstObservedUTC: observed[r.ID], MinimumFinal: l.MinimumFinal}
	if l.Status == "anchor_conflict" {
		return x
	}
	// A later reported close without a covering execution breaks continuity.
	// A separate tail after that close can still be examined independently.
	if tail == nil {
		for _, w := range windows {
			if w.Status == "closing_not_covered" && !instant(w.Closed).Before(instant(r.SourceTime)) {
				x.Method = "uncovered_close"
				return x
			}
		}
	}
	if l.AnchorFinal.Known() {
		x.Quantity = l.AnchorFinal
		x.LinearAverage = l.Steps[len(l.Steps)-1].Anchored.LinearAverage
	}
	if tail != nil {
		if !tail.AnchorFinal.Known() || x.Quantity.Known() && x.Quantity != tail.AnchorFinal {
			x.Method = "prior_close_conflict"
			x.Quantity = domain.Decimal{}
			x.LinearAverage = domain.Decimal{}
			return x
		}
		x.Method = tail.Status
		x.Quantity = tail.AnchorFinal
		x.LinearAverage = tail.Steps[len(tail.Steps)-1].Anchored.LinearAverage
	}
	// Earlier gaps need not invalidate a later independent opening window.
	if len(windows) > 0 && !x.Quantity.Known() && l.Status == "ambiguous_order_sequence" {
		w := windows[len(windows)-1]
		if w.EstimatedAtLastOrder.Known() && len(w.Orders) > 0 && w.Orders[len(w.Orders)-1].Record == r.ID {
			x.Method = "local_window_estimate"
			x.Quantity = w.EstimatedAtLastOrder
			_, cs, ok := walkOrders(rows[len(rows)-len(w.Orders):], zero())
			if ok && len(cs) == 1 {
				x.LinearAverage = cs[0].FinalLinearAverage
			}
		}
	}
	return x
}
