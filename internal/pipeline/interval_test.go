package pipeline

import (
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"testing"
)

func closedLife(id string, a, z, peak, volume int) Record {
	p := Record{ID: id, ReportedSide: "LONG", OpenTime: ledgerTime(a), CloseTime: ledgerTime(z), SourceTime: ledgerTime(z + 1), Amounts: map[string]Value{}}
	for name, n := range map[string]int{"max_qty": peak, "closed_qty": volume} {
		v := Value{Unit: "BTC"}
		v.Amount.Value = number(n)
		p.Amounts[name] = v
	}
	return p
}
func TestIntervalsPostCloseOrder(t *testing.T) {
	// Second opening order placed after the old close but before the fill.
	rows := ledgerRows(t, domain.Long, 3, -3, 5, -5)
	rows[2].SourceTime = ledgerTime(4)
	rows[3].EventTime, rows[3].SourceTime = ledgerTime(5), ledgerTime(5)
	g := &positionSeries{orders: rows, positions: []Record{closedLife("p", 1, 2, 3, 3), closedLife("q", 4, 5, 5, 5)}}
	s := PositionStudy{Counts: map[string]int{}}
	s.appendSeries(positionKey{side: "LONG"}, g)
	if g.invalid || s.Counts["historical_flat_candidate"] != 2 || s.Counts["order_spans_opening"] != 0 || s.Counts["hedge_check_unit_match"] != 2 {
		t.Fatal(s.Counts)
	}
	if e := s.reconcileOrders(4); e != nil {
		t.Fatal(e)
	}
	s.Windows[1].Orders[0].Record = s.Windows[0].Orders[0].Record
	if s.reconcileOrders(4) == nil {
		t.Fatal("duplicate not detected")
	}
}
func TestIntervalsTrueCrossingLocal(t *testing.T) {
	rows := ledgerRows(t, domain.Long, 3, -3, 5, -5, 7, -7)
	rows[1].SourceTime = ledgerTime(3)
	g := &positionSeries{orders: rows, positions: []Record{closedLife("p", 1, 2, 3, 3), closedLife("q", 3, 4, 5, 5), closedLife("r", 5, 6, 7, 7)}}
	s := PositionStudy{Counts: map[string]int{}}
	s.appendSeries(positionKey{side: "LONG"}, g)
	if g.invalid || s.Counts["ambiguous_history"] != 2 || s.Counts["order_spans_opening"] != 1 || s.Windows[2].Status != "historical_flat_candidate" {
		t.Fatal(s.Counts)
	}
}
func TestIntervalsNestedAndTied(t *testing.T) {
	ps := []Record{closedLife("a", 1, 9, 3, 3), closedLife("b", 2, 3, 1, 1), closedLife("c", 4, 5, 1, 1), closedLife("d", 10, 12, 1, 1)}
	out := intervals(ps)
	if !out[0].bad || !out[1].bad || !out[2].bad || out[3].bad {
		t.Fatal(out)
	}
	old := ps[0]
	old.SourceTime = ledgerTime(2)
	old.CloseTime = domain.Timestamp{}
	if x := intervals([]Record{old, ps[0]}); len(x) != 1 || x[0].bad {
		t.Fatal(x)
	}
	old.SourceTime = ps[0].SourceTime
	if x := intervals([]Record{old, ps[0]}); !x[0].bad {
		t.Fatal("unresolved tie")
	}
}
func TestNetTailReversalAndGuards(t *testing.T) {
	rows := ledgerRows(t, domain.Long, 3, -3, 4, -7, 1)
	for i := range rows {
		rows[i].PositionSide = domain.Both
	}
	p := closedLife("p", 1, 2, 3, 3)
	k, h := positionKey{side: "BOTH"}, positionKey{side: "LONG"}
	run := func(rs []Record, ps ...Record) NetSeries {
		s := PositionStudy{Counts: map[string]int{}}
		s.netSeries(k, map[positionKey]*positionSeries{k: {orders: rs}, h: {positions: ps}})
		return s.NetOrders[0]
	}
	if x := run(rows, p); x.SignedLast.String() != "-2" || x.LastDirection != "short" || x.LastLinearAverage.String() != "130" || x.Tail[1].Action != "reverse" || x.Tail[1].Closed.String() != "4" || x.Tail[1].Opened.String() != "3" {
		t.Fatal(x)
	}
	if x := run(rows[:2], p); x.LastDirection != "flat" || x.SignedLast != zero() {
		t.Fatal(x)
	}
	if x := run(rows[:3], p); x.LastDirection != "long" {
		t.Fatal(x)
	}
	if run(rows).SignedLast.Known() || run(rows, closedLife("a", 1, 2, 4, 3)).SignedLast.Known() {
		t.Fatal("unverified start")
	}
	unresolved := closedLife("later", 3, 5, 4, 4)
	unresolved.CloseTime = domain.Timestamp{}
	if run(rows, p, unresolved).SignedLast.Known() {
		t.Fatal("later history ignored")
	}
	rows[3].SourceTime = rows[4].EventTime
	if run(rows, p).SignedLast.Known() {
		t.Fatal("overlapping tail")
	}
}
func TestNetEarlierGapAndBalance(t *testing.T) {
	rows := ledgerRows(t, domain.Long, 2, -2, 4, -1, -3, 9)
	for i := range rows {
		rows[i].PositionSide = domain.Both
	}
	rows[0].SourceTime = ledgerTime(2)
	k, h := positionKey{side: "BOTH"}, positionKey{side: "LONG"}
	p := closedLife("c", 3, 5, 4, 4)
	s := PositionStudy{Counts: map[string]int{}}
	s.netSeries(k, map[positionKey]*positionSeries{k: {orders: rows}, h: {positions: []Record{p}}})
	if s.NetOrders[0].SignedLast.String() != "9" || s.Counts["net_balance_unit_match"] != 1 {
		t.Fatal(s)
	}
	if balanceResult("LONG", rows[2:5], closedLife("c", 3, 5, 4, 5)) != "closed_qty_conflict" {
		t.Fatal("volume")
	}
	if balanceResult("LONG", rows[2:5], closedLife("c", 3, 5, 5, 4)) != "max_qty_conflict" {
		t.Fatal("peak")
	}
}
func TestFullReviewFrozenPair(t *testing.T) {
	o := completeSample(t, t.TempDir())
	if _, e := Accept(t.Context(), o, ""); e != nil {
		t.Fatal(e)
	}
	f, s, v, e := FullReview(t.Context(), o.Output, o.Runtime, 30, nil)
	if e != nil || f.Summary.Digest != v.Digest || !v.ExistingPairMatched || s.DecisionEligible || v.Counts["orders_accounted"] != 3 || v.Counts["net_last_unknown"] != 1 {
		t.Fatal(v, e)
	}
}

func TestIntervalsUnitsAndNetOverlap(t *testing.T) {
	rows := ledgerRows(t, domain.Short, 3, -3)
	p := closedLife("short", 1, 2, 3, 3)
	p.ReportedSide = "SHORT"
	if balanceResult("SHORT", rows, p) != "unit_match" {
		t.Fatal("short balance")
	}
	v := p.Amounts["closed_qty"]
	v.Unit = "contracts"
	p.Amounts["closed_qty"] = v
	if estimateWindow(positionKey{side: "SHORT"}, rows, &p, false).Status != "mixed_units" {
		t.Fatal("incompatible quantity")
	}
	s := PositionStudy{Counts: map[string]int{}, Windows: []OrderWindow{{Status: "missing_orders", PositionRecord: "short"}, {Status: "missing_orders", PositionRecord: "other"}}, NetOrders: []NetSeries{{Matched: []OrderWindow{{PositionRecord: "short"}}}}}
	if e := s.reconcileOrders(0); e != nil || s.Counts["missing_window_matched_by_net"] != 1 || s.Counts["missing_window_unmatched"] != 1 {
		t.Fatal(s.Counts, e)
	}
}
