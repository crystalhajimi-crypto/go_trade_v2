package signal

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

var base = time.Date(2026, 12, 29, 10, 5, 0, 0, time.UTC)

func dec(s string) domain.Decimal {
	v, err := domain.ParseDecimal(s)
	if err != nil {
		panic(err)
	}
	return v
}

func config(mode Mode) Config {
	return Config{Stream: "fixture", RunID: "fixture-run", Mode: mode, TTLSeconds: 60}
}

func example() Item {
	trader := domain.SourceTraderKey{Source: "binance_copy", ExternalID: "fixture-trader"}
	return Item{Seq: 1, Event: Event{
		EventID: "event1", RecordID: "record1", Trader: trader,
		Instrument:   domain.InstrumentKey{Venue: "binance", Market: "futures", ContractType: "perpetual", Symbol: "BTCUSDT"},
		PositionSide: domain.Long, Action: "open", Quantity: dec("2"), QuantityUnit: "base_asset",
		Before: dec("0"), After: dec("2"), SourcePrice: dec("123"), PriceUnit: "USDT",
		EventAt: base.Add(-5 * time.Minute), ObservedAt: base.Add(-time.Second), AvailableAt: base,
		Publication: "accepted-action-pub", Proof: "verified-receipt", EvidenceIDs: []string{"e1", "e2"},
		Quality: domain.QualityKnown, DecisionEligible: true, ResearchQualified: true, ActiveAuthorized: true, Live: true,
	}, Watch: Watch{Trader: trader, Publication: "accepted-watch-pub", Kind: "top10", AvailableAt: base.Add(-time.Hour), ExpiresAt: base.Add(time.Hour), DecisionEligible: true, Selected: true}}
}

func TestDirectActions(t *testing.T) {
	for _, side := range []domain.PositionSide{domain.Long, domain.Short} {
		for _, action := range []struct {
			name, before, after string
			reduce              bool
		}{
			{"open", "0", "2", false}, {"add", "1", "3", false}, {"reduce", "3", "1", true}, {"close", "2", "0", true},
		} {
			v := example()
			v.Event.Action, v.Event.PositionSide = action.name, side
			v.Event.Before, v.Event.After = dec(action.before), dec(action.after)
			d, err := Decide(config(Replay), v, base)
			if err != nil || d.Status != Accepted || d.Intent == nil || d.Signal == nil || d.Intent.ReduceOnly != action.reduce {
				t.Fatalf("%v %s: %+v %v", side, action.name, d, err)
			}
			if !d.Intent.SimulationOnly || d.Intent.Mode != Replay || !d.Intent.SubmittedAt.Equal(base) || !d.Intent.NextMinute.Equal(base.Add(time.Minute)) || d.Signal.SourcePrice != dec("123") {
				t.Fatalf("time or original price changed: %+v", d)
			}
			if _, ok := d.Alert(base); ok {
				t.Fatal("historical alert")
			}
			d2, _ := Decide(config(Replay), v, base)
			if !reflect.DeepEqual(d, d2) {
				t.Fatal("nondeterministic decision")
			}
		}
	}
}

func TestSelectionAndTimeGates(t *testing.T) {
	cases := []struct {
		name, reason string
		edit         func(*Item)
	}{
		{"research", "upstream_not_eligible", func(x *Item) { x.Event.DecisionEligible = false }},
		{"not qualified", "upstream_not_eligible", func(x *Item) { x.Event.ResearchQualified = false }},
		{"inactive", "upstream_not_eligible", func(x *Item) { x.Event.ActiveAuthorized = false }},
		{"conflict", "upstream_not_eligible", func(x *Item) { x.Event.Quality = domain.QualityConflict }},
		{"missing proof", "upstream_not_eligible", func(x *Item) { x.Event.Proof = "" }},
		{"no unit", "unverified_action_or_quantity", func(x *Item) { x.Event.QuantityUnit = "" }},
		{"unknown quantity", "unverified_action_or_quantity", func(x *Item) { x.Event.Quantity = domain.Decimal{} }},
		{"wrong delta", "unverified_action_or_quantity", func(x *Item) { x.Event.After = dec("3") }},
		{"both", "unverified_action_or_quantity", func(x *Item) { x.Event.PositionSide = domain.Both }},
		{"reverse", "unverified_action_or_quantity", func(x *Item) { x.Event.Action = "reverse" }},
		{"no availability", "unknown_or_conflicting_time", func(x *Item) { x.Event.AvailableAt = time.Time{} }},
		{"later observation", "unknown_or_conflicting_time", func(x *Item) { x.Event.AvailableAt = base.Add(-2 * time.Second) }},
		{"research watch", "watch_not_effective", func(x *Item) { x.Watch.DecisionEligible = false }},
		{"removed", "watch_not_effective", func(x *Item) { x.Watch.Selected = false }},
		{"watch expired", "watch_not_effective", func(x *Item) { x.Watch.ExpiresAt = base }},
		{"wrong watch", "watch_not_effective", func(x *Item) { x.Watch.Trader.ExternalID = "other" }},
		{"history", "historical_input_not_live", func(x *Item) { x.Event.Live = false }},
		{"revoked", "revoked", func(x *Item) { x.Event.Revoked = true }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			x := example()
			tc.edit(&x)
			d, err := Decide(config(Live), x, base)
			if err != nil || d.Status != Rejected || d.Reason != tc.reason || d.Signal != nil || d.Intent != nil {
				t.Fatalf("%+v %v", d, err)
			}
		})
	}
	x := example()
	x.Watch.AvailableAt = base.Add(time.Second)
	if _, err := Decide(config(Live), x, base); !errors.Is(err, domain.ErrNotReady) {
		t.Fatalf("future watch: %v", err)
	}
	x = example()
	x.Event.AvailableAt = base.Add(time.Second)
	if _, err := Decide(config(Live), x, base); !errors.Is(err, domain.ErrNotReady) {
		t.Fatalf("future event: %v", err)
	}
	x = example()
	d, err := Decide(config(Live), x, base.Add(time.Minute))
	if err != nil || d.Status != Expired || d.Intent != nil {
		t.Fatalf("expiry: %+v %v", d, err)
	}
	x = example()
	x.Watch.Kind = "manual"
	x.Event.SourcePrice = domain.Decimal{}
	x.Event.PriceUnit = ""
	d, err = Decide(config(Live), x, base)
	if err != nil || d.Status != Accepted || d.Signal.SourcePrice.Known() {
		t.Fatalf("optional price/manual: %+v %v", d, err)
	}
	if _, ok := d.Alert(base); !ok {
		t.Fatal("live alert unavailable")
	}
	if _, ok := d.Alert(base.Add(time.Minute)); ok {
		t.Fatal("expired alert")
	}
}

func mustClock(t *testing.T, at time.Time) *domain.ManualClock {
	t.Helper()
	c, err := domain.NewManualClock(at)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestJournalRecoveryAndCorrection(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "m06.db")
	c := config(Live)
	j, err := Create(ctx, path, c)
	if err != nil {
		t.Fatal(err)
	}
	x := example()
	clock := mustClock(t, base)
	apply := func(after int64, page ...Item) {
		t.Helper()
		if n, err := j.Apply(ctx, after, page, clock); err != nil || n != after+int64(len(page)) {
			t.Fatalf("apply=%d %v", n, err)
		}
	}
	apply(0, x)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = Open(ctx, path, c)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	apply(0, x)
	rows, err := j.Read(ctx, 0, 100)
	if err != nil || len(rows) != 1 || rows[0].Status != Accepted {
		t.Fatalf("%+v %v", rows, err)
	}
	a, ok, err := j.CurrentAlert(ctx, 1, base)
	if err != nil || !ok || a.ID != rows[0].Signal.ID {
		t.Fatalf("alert=%+v %v %v", a, ok, err)
	}
	id := a.ID
	y := x
	y.Seq = 2
	y.Event.EvidenceIDs = []string{"e2", "e1"}
	apply(1, y)
	z := x
	z.Seq = 3
	z.Event.RecordID = "revision2"
	z.Event.Revoked = true
	z.Event.AvailableAt = base.Add(time.Second)
	if err := clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	apply(2, z)
	rows, err = j.Read(ctx, 1, 100)
	if err != nil || len(rows) != 2 || rows[0].Status != Duplicate || rows[1].Status != Invalidated || !reflect.DeepEqual(rows[1].Invalidates, []string{id}) {
		t.Fatalf("%+v %v", rows, err)
	}
	if _, ok, err = j.CurrentAlert(ctx, 1, base.Add(time.Second)); err != nil || ok {
		t.Fatalf("invalidated alert %v %v", ok, err)
	}
	w := x
	w.Seq = 4
	w.Event.EventID = "alias"
	w.Event.RecordID = "revision2"
	apply(3, w)
	rows, err = j.Read(ctx, 3, 100)
	if err != nil || len(rows) != 1 || rows[0].Status != Invalidated || rows[0].Intent != nil {
		t.Fatalf("alias %+v %v", rows, err)
	}
	c.RunID = "other"
	if other, err := Open(ctx, path, c); err == nil {
		other.Close()
		t.Fatal("wrong scope allowed")
	}
}

func TestAtomicBatchRetryAndReplay(t *testing.T) {
	ctx := context.Background()
	j, err := Create(ctx, filepath.Join(t.TempDir(), "replay.db"), config(Replay))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	x := example()
	y := x
	y.Seq = 2
	y.Event.EventID = "other"
	y.Event.RecordID = "other-record"
	y.Event.AvailableAt = base.Add(time.Second)
	clock := mustClock(t, base)
	if _, err = j.Apply(ctx, 0, []Item{x, y}, clock); err == nil {
		t.Fatal("future batch accepted")
	}
	if n, err := j.Cursor(ctx); err != nil || n != 0 {
		t.Fatalf("rollback %d %v", n, err)
	}
	if _, err = j.Apply(ctx, 0, []Item{x}, clock); err != nil {
		t.Fatal(err)
	}
	if _, err = j.Apply(ctx, 0, []Item{x}, clock); err != nil {
		t.Fatal(err)
	}
	x.Event.SourcePrice = dec("999")
	if _, err = j.Apply(ctx, 0, []Item{x}, clock); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("sequence conflict %v", err)
	}
	if err = clock.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err = j.Apply(ctx, 2, []Item{{Seq: 3}}, clock); !errors.Is(err, domain.ErrGap) {
		t.Fatalf("cursor gap %v", err)
	}
	if _, err = j.Apply(ctx, 1, []Item{y}, clock); err != nil {
		t.Fatal(err)
	}
	rows, err := j.Read(ctx, 0, 2)
	if err != nil || len(rows) != 2 || rows[0].Status != Accepted || rows[1].Status != Accepted {
		t.Fatalf("%+v %v", rows, err)
	}
	if rows[0].Signal.ID == rows[1].Signal.ID {
		t.Fatal("distinct events merged")
	}
	if _, ok, err := j.CurrentAlert(ctx, 1, base); err != nil || ok {
		t.Fatal("replay alert", err)
	}
	if _, err := j.Read(ctx, 3, 1); !errors.Is(err, domain.ErrGap) {
		t.Fatal("invalid query cursor", err)
	}
}

func TestJournalRejectsOtherV2AndExistingPath(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "other.db")
	db, err := storage.Create(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	if j, err := Open(ctx, path, config(Live)); err == nil {
		j.Close()
		t.Fatal("opened non-M06 database")
	}
	if j, err := Create(ctx, path, config(Live)); err == nil {
		j.Close()
		t.Fatal("overwrote database")
	}
}

func TestAlertWireContract(t *testing.T) {
	d, err := Decide(config(Live), example(), base)
	if err != nil {
		t.Fatal(err)
	}
	a, ok := d.Alert(base)
	if !ok {
		t.Fatal("missing alert")
	}
	b, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	// Mirrors M08 TradeSignal keys; no private source identity/position payload.
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(b, &fields); err != nil {
		t.Fatal(err)
	}
	expected := []string{"id", "instrument", "action", "available_at", "observed_at", "event_at", "expires_at", "evidence_ids", "version", "decision_eligible", "live"}
	if len(fields) != len(expected) {
		t.Fatalf("fields %s", b)
	}
	for _, k := range expected {
		if _, ok := fields[k]; !ok {
			t.Fatal("missing", k)
		}
	}
}

type feedFunc func(context.Context, string, int64, int) (PublicationPage, error)

func (f feedFunc) ReadPage(c context.Context, s string, a int64, l int) (PublicationPage, error) {
	return f(c, s, a, l)
}

func TestPumpLiveReadinessAndResume(t *testing.T) {
	ctx := context.Background()
	j, err := Create(ctx, filepath.Join(t.TempDir(), "live.db"), config(Live))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	clock := mustClock(t, base.Add(time.Second))
	notReady := feedFunc(func(context.Context, string, int64, int) (PublicationPage, error) { return PublicationPage{}, nil })
	if n, err := j.PumpLive(ctx, notReady, clock); n != 0 || !errors.Is(err, domain.ErrNotReady) {
		t.Fatalf("not ready %d %v", n, err)
	}
	if _, err := j.PumpLive(ctx, nil, clock); !errors.Is(err, domain.ErrNotReady) {
		t.Fatal(err)
	}
	feed := feedFunc(func(_ context.Context, s string, a int64, l int) (PublicationPage, error) {
		if s != "fixture" || l != MaxPage {
			t.Fatal("invalid feed query")
		}
		p := PublicationPage{Stream: s, Ready: true}
		if a == 0 {
			p.Items = []Item{example()}
		} else if a != 1 {
			t.Fatalf("unexpected cursor %d", a)
		}
		return p, nil
	})
	for i := 0; i < 2; i++ {
		if n, err := j.PumpLive(ctx, feed, clock); n != 1 || err != nil {
			t.Fatalf("pump %d %v", n, err)
		}
	}
	rows, err := j.Read(ctx, 0, 100)
	if err != nil || len(rows) != 1 || rows[0].Signal == nil {
		t.Fatalf("rows %+v %v", rows, err)
	}
	s := rows[0].Signal
	if s.SourceDelayMS != 299000 || s.ProcessingDelayMS != 1000 || s.DispatchDelayMS != 1000 {
		t.Fatalf("delay %+v", s)
	}
}

func TestCrossIdentityCollisionInvalidatesBoth(t *testing.T) {
	ctx := context.Background()
	j, err := Create(ctx, filepath.Join(t.TempDir(), "collision.db"), config(Live))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	x := example()
	y := x
	y.Seq = 2
	y.Event.EventID = "other"
	y.Event.RecordID = "other-record"
	clock := mustClock(t, base)
	if _, err := j.Apply(ctx, 0, []Item{x, y}, clock); err != nil {
		t.Fatal(err)
	}
	z := x
	z.Seq = 3
	z.Event.RecordID = y.Event.RecordID
	if _, err := j.Apply(ctx, 2, []Item{z}, clock); err != nil {
		t.Fatal(err)
	}
	rows, err := j.Read(ctx, 2, 1)
	if err != nil || len(rows) != 1 || rows[0].Status != Invalidated || len(rows[0].Invalidates) != 2 {
		t.Fatalf("%+v %v", rows, err)
	}
	for seq := int64(1); seq <= 2; seq++ {
		if _, ok, err := j.CurrentAlert(ctx, seq, base); err != nil || ok {
			t.Fatalf("%d %v %v", seq, ok, err)
		}
	}
}
