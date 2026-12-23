package pipeline

import (
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"testing"
	"time"
)

func TestWindowStudy(t *testing.T) {
	ts := func(i int) domain.Timestamp { x, _ := domain.NewTimestamp(time.Unix(int64(i), 0)); return x }
	order := func(i int, q string, side domain.Side) Record {
		r := Record{EventTime: ts(i), SourceTime: ts(i), Side: side, PositionSide: domain.Long, Amounts: map[string]Value{}}
		v := Value{}
		v.Amount.Value = mustDecimal(t, q)
		r.Amounts["quantity"] = v
		return r
	}
	k := positionKey{symbol: "ETHUSDT", side: "LONG"}
	o := []Record{order(1, "2066.115", domain.Buy), order(2, "1027.539", domain.Buy), order(3, "1043.754", domain.Buy), order(4, "66.225", domain.Buy)}
	p := Record{OpenTime: ts(1)}
	w := estimateWindow(k, o, &p, false)
	if w.EstimatedAtLastOrder.String() != "4203.633" || w.Orders[0].Candidate.Action != "open" || w.Orders[3].Candidate.Action != "add" {
		t.Fatal(w)
	}
	w = estimateWindow(k, o, nil, false)
	if w.EstimatedAtLastOrder.Known() || w.NetChange.String() != "4203.633" {
		t.Fatal(w)
	}
	w = estimateWindow(k, o[1:], &p, false)
	if w.EstimatedAtLastOrder.Known() {
		t.Fatal(w)
	}
	o = append(o, order(5, "3.633", domain.Sell), order(6, "4200", domain.Sell))
	p.CloseTime = ts(6)
	w = estimateWindow(k, o, &p, false)
	if w.Status != "historical_flat_candidate" || w.Orders[4].Candidate.Action != "reduce" || w.Orders[5].Candidate.Action != "close" {
		t.Fatal(w)
	}
	o[5].EventTime = ts(5)
	if estimateWindow(k, o, &p, false).EstimatedAtLastOrder.Known() {
		t.Fatal("ambiguous order accepted")
	}
	p.CloseTime = ts(8)
	short := []Record{order(1, "242.974", domain.Sell)}
	for i := 0; i < 4; i++ {
		short = append(short, order(8, "60", domain.Buy))
	}
	for i := range short {
		short[i].PositionSide = domain.Short
	}
	k.side = "SHORT"
	if w = estimateWindow(k, short, &p, false); w.Status != "ambiguous_order_sequence" {
		t.Fatal(w)
	}
	for i := 1; i <= 4; i++ {
		short[i].EventTime = ts(i + 4)
		short[i].SourceTime = ts(i + 4)
	}
	if w = estimateWindow(k, short, &p, false); w.Status != "closing_conflict" || w.NetChange.String() != "2.974" {
		t.Fatal(w)
	}
}
func TestStudyOnPublication(t *testing.T) {
	o := completeSample(t, t.TempDir())
	if _, e := Build(t.Context(), o); e != nil {
		t.Fatal(e)
	}
	s, e := EstimatePositions(t.Context(), o.Output)
	if e != nil || s.DecisionEligible || s.Counts["radar_open"] != 1 || s.Counts["net_order"] != 3 || s.Counts["unsupported_order"] != 0 {
		t.Fatal(e, s.Counts)
	}
}
