package pipeline

import (
	"testing"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

func TestCloseGapNeverSuppliesMissingFill(t *testing.T) {
	k := positionKey{side: "LONG"}
	p := closedLife("p", 1, 3, 4, 4)
	for _, tc := range []struct {
		last int
		want string
	}{{-4, "unit_match"}, {-2, "residual"}, {-5, "path_conflict"}} {
		rows := ledgerRows(t, domain.Long, 4, tc.last)
		w := estimateWindow(k, rows, &p, false)
		if w.Status != "closing_not_covered" || w.BalanceCheck != tc.want || w.EstimatedAtLastOrder.Known() || w.Orders[1].Candidate != nil {
			t.Fatal(w)
		}
		windows := []OrderWindow{w}
		l := orderLedger(k, &positionSeries{orders: rows}, windows)
		x := lastOrder(l, nil, windows, rows, nil)
		if x.Quantity.Known() || x.LinearAverage.Known() {
			t.Fatal(x)
		}
	}
}
func TestAnchorConflictCannotBeOverriddenByTail(t *testing.T) {
	rows := ledgerRows(t, domain.Long, 1)
	x := lastOrder(OrderLedger{Status: "anchor_conflict"}, &OrderLedger{AnchorFinal: number(4)}, nil, rows, nil)
	if x.Method != "anchor_conflict" || x.Quantity.Known() {
		t.Fatal(x)
	}
}
func TestAssetMetadataDoesNotCertifyUnit(t *testing.T) {
	r := ledgerRows(t, domain.Long, 1)[0]
	r.Base, r.Quote, r.Symbol = "BTC", "USDT", "BTCUSDT"
	v := r.Amounts["quantity"]
	v.Unit = ""
	r.Amounts["quantity"] = v
	w := estimateWindow(positionKey{side: "LONG"}, []Record{r}, nil, false)
	if quantityEvidence(r) != "base_quote_only" || w.Unit != "" {
		t.Fatal(w)
	}
	r.Symbol = "BTCUSD"
	if quantityEvidence(r) != "symbol_unconfirmed" {
		t.Fatal(r)
	}
	r.Base = ""
	if quantityEvidence(r) != "missing_assets" {
		t.Fatal(r)
	}
}
func TestRadarQuantityGate(t *testing.T) {
	r := ledgerRows(t, domain.Short, 2)[0]
	v := r.Amounts["quantity"]
	v.Amount.Value = number(3)
	r.Amounts["before_qty"] = v
	v.Amount.Value = number(1)
	r.Amounts["after_qty"] = v
	if radarEvidence(r) != "matched" {
		t.Fatal(r)
	}
	r.Amounts["quantity"] = v
	if radarEvidence(r) != "delta_conflict" {
		t.Fatal(r)
	}
	r.Amounts["before_qty"] = v
	if radarEvidence(r) != "unchanged" {
		t.Fatal(r)
	}
	v.Unit = "contracts"
	r.Amounts["quantity"] = v
	if radarEvidence(r) != "unit_conflict" {
		t.Fatal(r)
	}
}
