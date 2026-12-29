package pipeline

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

func TestEvidenceReviewAndCoverage(t *testing.T) {
	o := completeSample(t, t.TempDir())
	ctx := t.Context()
	if _, e := Build(ctx, o); e != nil {
		t.Fatal(e)
	}
	xs := receiptsFor(t, o)
	cut := xs[2].AvailableAt
	f, e := os.Create(o.Output + ".jsonl")
	if e != nil {
		t.Fatal(e)
	}
	for _, x := range xs {
		if e = json.NewEncoder(f).Encode(x); e != nil {
			t.Fatal(e)
		}
	}
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	a, e := EvidenceReview(ctx, o, f.Name(), cut)
	if e != nil || !a.Complete || a.DecisionEligible || a.Raw["archive/binance_copy/order"] != 1 || a.Raw["runtime/binance_copy/order"] != 3 || a.Economics["binance_copy/order/explicit"] != 3 || !a.PrefixChecked || a.Timing["actions"] != 3 {
		t.Fatal(a, e)
	}
	for _, tc := range []struct {
		reason string
		mutate func(*Receipt)
	}{
		{"coverage_gap", func(r *Receipt) { r.Coverage = nil }},
		{"coverage_gap", func(r *Receipt) { r.Coverage.KnownAt = cut.Add(time.Hour) }},
		{"discontinuity", func(r *Receipt) { r.Coverage.Sequence++ }},
		{"discontinuity", func(r *Receipt) { r.Coverage.Batch = "another" }},
		{"terms_time", func(r *Receipt) { r.Terms.KnownAt = cut.Add(time.Hour) }},
		{"invalid_multiplier", func(r *Receipt) { r.Terms.BasePerUnit = number(2) }},
		{"missing_terms", func(r *Receipt) { r.Terms = nil }},
		{"time_conflict", func(r *Receipt) { r.ProcessedAt = cut.Add(time.Hour) }},
	} {
		bad := receiptsFor(t, o)
		tc.mutate(&bad[1])
		res, e := replay(ctx, o.Output, bad, cut)
		if e != nil || len(res.Actions) != 1 || res.Excluded[tc.reason] == 0 {
			t.Fatal(tc.reason, res.Excluded, e)
		}
	}
	bad := receiptsFor(t, o)
	bad[0].Coverage.AnchorProof = ""
	res, e := replay(ctx, o.Output, bad, cut)
	if e != nil || len(res.Actions) != 0 || res.Excluded["unverified_opening"] != 1 {
		t.Fatal(res, e)
	}
	o.Runtime = o.Archive
	if _, e = EvidenceReview(ctx, o, "", time.Time{}); e == nil {
		t.Fatal("wrong input accepted")
	}
}
func TestMissingTimeDoesNotHideBalance(t *testing.T) {
	p := closedLife("x", 1, 5, 3, 3)
	p.SourceTime = domain.Timestamp{}
	s := PositionStudy{Counts: map[string]int{}}
	s.appendSeries(positionKey{side: "LONG"}, &positionSeries{orders: ledgerRows(t, domain.Long, 3, -3), positions: []Record{p}})
	if s.Counts["gap_math_unit_match"] != 1 || s.Counts["gap_clock_unknown_update"] != 1 || s.Counts["closing_not_covered"] != 1 || s.Windows[0].EstimatedAtLastOrder.Known() {
		t.Fatal(s.Counts)
	}
}
func TestExactContractProof(t *testing.T) {
	r := ledgerRows(t, domain.Long, 5)[0]
	r.Kind = "order"
	r.Base = "BTC"
	r.ContractType = "PERPETUAL"
	r.Market = "UM"
	v := r.Amounts["quantity"]
	v.Unit = "CONTRACT"
	r.Amounts["quantity"] = v
	m := map[string]any{"contractSize": "0.001", "contractSizeUnit": "BTC", "baseQty": "0.005"}
	c := map[string]int{}
	economics(r, m, c)
	if c["/order/conversion_source_match"] != 1 {
		t.Fatal(c)
	}
	m["contractMultiplier"] = "10"
	economics(r, m, c)
	if c["/order/multiplier_conflict"] != 1 {
		t.Fatal(c)
	}
}

func TestRadarReplayRetainsPair(t *testing.T) {
	o := completeSample(t, t.TempDir())
	ctx := t.Context()
	if _, e := Build(ctx, o); e != nil {
		t.Fatal(e)
	}
	db, e := openResearch(ctx, o.Output)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	x := receiptsFor(t, o)[0]
	x.Terms = nil
	x.Before = zero()
	if e = db.QueryRow("SELECT record_id,pointer,path FROM evidence WHERE origin='runtime' AND kind='event'").Scan(&x.RecordID, &x.Request, &x.Path); e != nil {
		t.Fatal(e)
	}
	a, e := replay(ctx, o.Output, []Receipt{x}, x.AvailableAt)
	if e != nil || len(a.Actions) != 1 || a.Actions[0].Behavior.After != number(1) {
		t.Fatal(a, e)
	}
}

func TestOrderTermsValidityAndNoMutation(t *testing.T) {
	r := ledgerRows(t, domain.Long, 2)[0]
	r.Kind = "order"
	r.Trader.Source = "binance_copy"
	r.Symbol = "BTCUSDT"
	v := r.Amounts["quantity"]
	v.Unit = ""
	r.Amounts["quantity"] = v
	now := instant(r.EventTime)
	p := OrderTerms{RecordID: r.ID, Proof: "fixture", Base: "BTC", Quote: "USDT", Symbol: r.Symbol, Unit: "CONTRACT", BasePerUnit: mustDecimal(t, "0.01"), Market: "UM", Contract: "PERPETUAL", KnownAt: now, ValidFrom: now.Add(-time.Hour), ValidUntil: now.Add(time.Hour)}
	got, reason := p.apply(r, now)
	if reason != "" || got.Amounts["quantity"].Unit != "CONTRACT" || r.Amounts["quantity"].Unit != "" {
		t.Fatal(reason)
	}
	p.ValidUntil = now
	if _, reason = p.apply(r, now); reason != "terms_time" {
		t.Fatal(reason)
	}
	p.ValidUntil = now.Add(time.Hour)
	p.PnLCurrency = "USDC"
	r.Amounts["reported_pnl"] = Value{Unit: "USDT"}
	if _, reason = p.apply(r, now); reason != "pnl_currency_conflict" {
		t.Fatal(reason)
	}
}
