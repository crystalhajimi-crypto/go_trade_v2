package pipeline

import (
	"strconv"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

func ledgerTime(i int) domain.Timestamp {
	t, _ := domain.NewTimestamp(time.Unix(int64(i)*60, 0))
	return t
}
func ledgerRows(t *testing.T, side domain.PositionSide, quantities ...int) []Record {
	t.Helper()
	rows := make([]Record, len(quantities))
	for i, q := range quantities {
		buy := (q > 0) == (side == domain.Long)
		if q < 0 {
			q = -q
		}
		s := domain.Sell
		if buy {
			s = domain.Buy
		}
		r := Record{ID: strconv.Itoa(i + 1), PositionSide: side, Side: s, EventTime: ledgerTime(i + 1), SourceTime: ledgerTime(i + 1), Amounts: map[string]Value{}}
		for field, n := range map[string]int{"quantity": q, "avg_price": 100 + i*10} {
			v := Value{Unit: "BTC"}
			v.Amount.Value = mustDecimal(t, strconv.Itoa(n))
			r.Amounts[field] = v
		}
		rows[i] = r
	}
	return rows
}
func TestLedgerEightActions(t *testing.T) {
	for _, side := range []domain.PositionSide{domain.Long, domain.Short} {
		rows := ledgerRows(t, side, 100, 200, -50, 150, -200, -200, 500, -100, 200)
		l := orderLedger(positionKey{side: string(side)}, &positionSeries{orders: rows}, nil)
		if l.AnchorFinal.Known() || l.MinimumFinal.String() != "600" || len(l.MinimumScenarioCycles) != 2 {
			t.Fatal(l)
		}
		for i, action := range []string{"open", "add", "reduce", "add", "reduce", "close", "open", "reduce", "add"} {
			if l.Steps[i].MinimumScenario.Action != action || l.Steps[i].Anchored != nil {
				t.Fatal(i, l.Steps[i])
			}
		}
		c := l.MinimumScenarioCycles[0]
		if c.Adds != 2 || c.Reductions != 2 || !c.Ended || c.Peak.String() != "400" || c.Increased.String() != "450" || c.Decreased.String() != "450" || *c.HoldingMS != 300000 || *c.ToPeakMS != 180000 || *c.ExitPhaseMS != 180000 || *l.Steps[3].MinimumScenario.SameActionIntervalMS != 120000 || *l.Steps[3].PreviousOrderMS != 60000 {
			t.Fatal(c)
		}
		if l.MinimumScenarioCycles[1].HoldingMS != nil || l.Steps[6].MinimumScenario.LinearAverage.String() != "160" {
			t.Fatal("reopen")
		}
	}
}
func TestLedgerWeightedCosts(t *testing.T) {
	for _, side := range []domain.PositionSide{domain.Long, domain.Short} {
		rows := ledgerRows(t, side, 2, 2, -1, -3)
		states, cycles, ok := walkOrders(rows, zero())
		want := "90"
		if side == domain.Short {
			want = "-90"
		}
		if !ok || states[2].LinearAverage.String() != "105" || states[3].LinearAverage.Known() || cycles[0].LinearGross.String() != want {
			t.Fatal(states, cycles)
		}
	}
}
func TestLedgerReverseAndConflict(t *testing.T) {
	rows := ledgerRows(t, domain.Long, -100, 50, -150, 300, -100)
	k := positionKey{side: "LONG"}
	g := &positionSeries{orders: rows}
	p := OrderWindow{PositionRecord: "closed", Closed: ledgerTime(3)}
	l := orderLedger(k, g, []OrderWindow{p})
	if l.Status != "anchored_estimate" || l.AnchorInitial.String() != "200" || l.AnchorFinal.String() != "200" || !l.AnchoredCycles[0].PartialStart || l.AnchoredCycles[0].HoldingMS != nil || l.AnchoredCycles[0].LinearGross.Known() {
		t.Fatal(l)
	}
	p.Opened = ledgerTime(1)
	l = orderLedger(k, g, []OrderWindow{p})
	if l.ConflictReason != "incompatible_anchors" || l.Status != "anchor_conflict" || l.AnchorFinal.Known() || l.Anchors[0].Residual.String() != "200" {
		t.Fatal(l)
	}
	rows[1].EventTime = rows[0].EventTime
	if l = orderLedger(k, g, nil); l.MinimumFinal.Known() || l.Status != "ambiguous_order_sequence" {
		t.Fatal(l)
	}
}
func TestLedgerPriorClose(t *testing.T) {
	k := positionKey{side: "SHORT"}
	g := &positionSeries{orders: ledgerRows(t, domain.Short, 100, 200, -50, 150), positions: []Record{{ID: "p", OpenTime: ledgerTime(-2), CloseTime: ledgerTime(0)}}}
	s := PositionStudy{Counts: map[string]int{}}
	s.appendSeries(k, g)
	x := tailAfterClose(k, g, s.Windows)
	if x == nil || x.AnchorFinal.String() != "400" || *s.Windows[0].History.DurationMS != 120000 {
		t.Fatal(x, s.Windows)
	}
	g.orders[0].Side = domain.Buy
	x = tailAfterClose(k, g, s.Windows)
	if x == nil || x.AnchorFinal.Known() || x.Status != "prior_close_conflict" {
		t.Fatal(x)
	}
}
func TestReviewPositionPair(t *testing.T) {
	o := completeSample(t, t.TempDir())
	if _, err := Accept(t.Context(), o, ""); err != nil {
		t.Fatal(err)
	}
	_, v, err := ReviewPositionStudy(t.Context(), o.Output)
	if err != nil || !v.ExistingPairMatched || v.DecisionEligible || v.Verdict != "INSUFFICIENT_SAMPLE" || v.Counts["orders_accounted"] != 3 {
		t.Fatal(v, err)
	}
	if _, _, err = ReviewPositionStudy(t.Context(), o.Output+".recheck.db"); err == nil {
		t.Fatal("missing pair")
	}
}
func TestWindowHistoryAndPriorGap(t *testing.T) {
	k := positionKey{side: "LONG"}
	rows := ledgerRows(t, domain.Long, 10, 10, -5, -15, 7)
	p := Record{ID: "a", OpenTime: ledgerTime(1), CloseTime: ledgerTime(4), SourceTime: ledgerTime(4), Amounts: map[string]Value{}}
	peak := Value{}
	peak.Amount.Value = mustDecimal(t, "20")
	p.Amounts["max_qty"] = peak
	p.Amounts["closed_qty"] = peak
	g := &positionSeries{orders: rows, positions: []Record{p}}
	s := PositionStudy{Counts: map[string]int{}}
	s.appendSeries(k, g)
	l := orderLedger(k, g, s.Windows)
	tail := tailAfterClose(k, g, s.Windows)
	x := lastOrder(l, tail, s.Windows, rows, nil)
	if x.Quantity.String() != "7" || x.Method != "after_close_estimate" || *s.Windows[0].History.DurationMS != 180000 || s.Counts["binance_matched_duration"] != 1 || l.Status != "anchored_estimate" {
		t.Fatal(x, s.Counts, l.Status)
	}
	peak.Amount.Value = mustDecimal(t, "30")
	p.Amounts["max_qty"] = peak
	w := estimateWindow(k, rows[:4], &p, false)
	if w.Status != "peak_conflict" || orderLedger(k, g, []OrderWindow{w}).AnchorFinal.Known() {
		t.Fatal(w)
	}
}
