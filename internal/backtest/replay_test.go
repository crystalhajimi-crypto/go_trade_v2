package backtest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/signal"
)

var start = time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
var btc = domain.InstrumentKey{Venue: "binance", Market: "futures", ContractType: "perpetual", Symbol: "BTCUSDT"}

func dec(v string) domain.Decimal {
	d, err := domain.ParseDecimal(v)
	if err != nil {
		panic(err)
	}
	return d
}

type fixture struct {
	Batch
	fail bool
}

func (f fixture) Load(context.Context, Config) (Batch, error) { return f.Batch, nil }
func (f fixture) Verify(context.Context, Config, Batch) error {
	if f.fail {
		return errors.New("unverified")
	}
	return nil
}

func sample(prices ...string) (Config, *fixture) {
	c := Config{"unit", start, start.Add(time.Duration(len(prices)-1) * time.Minute), "1000", "fixed", "100", "0", "0", 60}
	f := &fixture{}
	f.Evidence = Receipts{"fixture", "fixture", "fixture", "fixture", "fixture", "fixture"}
	for i, p := range prices {
		f.Minutes = append(f.Minutes, Minute{start.Add(time.Duration(i) * time.Minute), map[domain.InstrumentKey]string{btc: p}, nil})
	}
	return c, f
}
func (f *fixture) event(seconds int, id, action, before, after, qty string) {
	tr := domain.SourceTraderKey{Source: "binance_copy", ExternalID: "fixture"}
	at := start.Add(time.Duration(seconds) * time.Second)
	f.Items = append(f.Items, signal.Item{Seq: int64(len(f.Items) + 1), Event: signal.Event{
		EventID: id, RecordID: id, Trader: tr, Instrument: btc, PositionSide: domain.Long, Action: action, Quantity: dec(qty), Before: dec(before), After: dec(after), QuantityUnit: "base_asset", SourcePrice: dec("777"), PriceUnit: "USDT",
		EventAt: at.Add(-6 * time.Minute), ObservedAt: at.Add(-time.Second), AvailableAt: at, Publication: "fixture", Proof: "fixture", EvidenceIDs: []string{id}, Quality: domain.QualityKnown, DecisionEligible: true, ResearchQualified: true, ActiveAuthorized: true},
		Watch: signal.Watch{Trader: tr, Kind: "top10", Selected: true, DecisionEligible: true, Publication: "fixture", AvailableAt: start.Add(-time.Hour), ExpiresAt: start.Add(time.Hour)}})
}
func run(t *testing.T, c Config, f *fixture) *Report {
	t.Helper()
	r, err := Run(context.Background(), c, f)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func TestReplay(t *testing.T) {
	c, f := sample("777", "100", "80", "120", "125")
	f.event(0, "a", "open", "0", "2", "2")
	f.event(0, "a", "open", "0", "2", "2")
	f.event(119, "b", "add", "2", "4", "2")
	f.event(120, "c", "reduce", "4", "2", "2")
	f.event(181, "d", "close", "2", "0", "2")
	r := run(t, c, f)
	if len(r.Trades) != 4 || len(r.Audit) != 1 || r.Trades[0].Price != "100" || r.Trades[1].Price != "80" || r.Trades[2].Remaining != "1.125" || r.Summary.Net != "75.625" || r.Summary.Drawdown != "0.02" || *r.Summary.WinRate != "1" {
		t.Fatalf("%+v %+v", r.Trades, r.Summary)
	}
	if !reflect.DeepEqual(r, run(t, c, f)) {
		t.Fatal("nondeterministic")
	}
	c.Mode = "equity_ratio"
	c.Size = "0.1"
	r = run(t, c, f)
	if r.Trades[1].Before != "980" || r.Trades[1].Quantity != "1.225" {
		t.Fatal(r.Trades)
	}
	f.Minutes[4].Opens[btc] = "1"
	later := run(t, c, f)
	if !reflect.DeepEqual(r.Trades[:3], later.Trades[:3]) || !reflect.DeepEqual(r.Curve[:4], later.Curve[:4]) {
		t.Fatal("future leak")
	}
}
func TestShortCost(t *testing.T) {
	c, f := sample("110", "100", "90")
	c.Size = "99"
	c.Fee = "10"
	c.Slip = "100"
	f.event(59, "a", "open", "0", "2", "2")
	f.event(60, "b", "close", "2", "0", "2")
	for i := range f.Items {
		f.Items[i].Event.PositionSide = domain.Short
	}
	f.Minutes[2].Funding = map[domain.InstrumentKey]Settlement{btc: {"0.01", "90"}}
	r := run(t, c, f)
	if r.Summary.Fees != "0.1899" || r.Summary.Funding != "0.9" || r.Summary.Realized != "8.1" || r.Summary.Net != "8.8101" || r.Positions[0].Settled != r.Summary.Net {
		t.Fatal(r.Summary)
	}
}
func TestGate(t *testing.T) {
	for name, change := range map[string]func(*Config, *fixture){
		"unverified":       func(c *Config, f *fixture) { f.fail = true },
		"missing receipt":  func(c *Config, f *fixture) { f.Evidence.Market = "" },
		"bad action":       func(c *Config, f *fixture) { f.Items[0].Event.DecisionEligible = false },
		"late watch":       func(c *Config, f *fixture) { f.Items[0].Watch.AvailableAt = start.Add(time.Minute) },
		"unknown":          func(c *Config, f *fixture) { f.Items[0].Event.ObservedAt = time.Time{} },
		"gap":              func(c *Config, f *fixture) { delete(f.Minutes[1].Opens, btc) },
		"missing mark":     func(c *Config, f *fixture) { delete(f.Minutes[2].Opens, btc) },
		"bad mode":         func(c *Config, f *fixture) { c.Mode = "unknown" },
		"missing fee":      func(c *Config, f *fixture) { c.Fee = "" },
		"exposure":         func(c *Config, f *fixture) { c.Size = "1001" },
		"missing baseline": func(c *Config, f *fixture) { f.event(65, "b", "close", "3", "0", "3") },
		"revision":         func(c *Config, f *fixture) { f.event(65, "a", "open", "0", "1", "1") },
		"expired watch":    func(c *Config, f *fixture) { f.Items[0].Watch.ExpiresAt = start.Add(time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			c, f := sample("1", "2", "3")
			f.event(1, "a", "open", "0", "1", "1")
			change(&c, f)
			if r, err := Run(context.Background(), c, f); err == nil || r != nil {
				t.Fatal("published invalid report")
			}
		})
	}
}
func TestQuery(t *testing.T) {
	c, f := sample("90", "100", "80")
	f.event(1, "a", "open", "0", "1", "1")
	if _, err := Execute(context.Background(), c, nil); !errors.Is(err, domain.ErrNotReady) {
		t.Fatal(err)
	}
	s, err := Execute(context.Background(), c, f)
	if err != nil {
		t.Fatal(err)
	}
	if s.result.Summary.WinRate != nil || s.result.Summary.Unrealized != "-20" {
		t.Fatal(s.result.Summary)
	}
	for _, section := range []string{"summary", "equity_curve", "trades", "positions", "audit", "funding"} {
		raw, err := s.Query(section, 0, 1)
		var p page
		if err != nil || json.Unmarshal(raw, &p) != nil || p.Status != "ready" || section == "equity_curve" && (p.Next == nil || *p.Next != 1) {
			t.Fatal(err, string(raw))
		}
	}
	if _, err = s.Query("trades", 2, 1); err == nil {
		t.Fatal("bad cursor")
	}
}

func TestCorrectionBeforeFillAndIsolation(t *testing.T) {
	c, f := sample("20", "100", "90")
	f.event(2, "one", "open", "0", "1", "1")
	f.event(3, "one", "open", "0", "2", "2")
	f.event(10, "two", "open", "0", "2", "2")
	f.event(11, "three", "open", "0", "3", "3")
	f.Items[3].Event.Trader.ExternalID = "other"
	f.Items[3].Watch.Trader = f.Items[3].Event.Trader
	r := run(t, c, f)
	if len(r.Audit) != 2 || len(r.Positions) != 2 || r.Summary.Net != "-20" || r.Trades[0].Seq != 3 {
		t.Fatal(r)
	}
}
func TestDelayedAvailabilityAndLoss(t *testing.T) {
	c, f := sample("1", "999", "100", "100")
	c.Fee = "10"
	f.event(65, "one", "open", "0", "1", "1")
	f.Items[0].Event.ObservedAt = start.Add(time.Second)
	f.event(121, "two", "close", "1", "0", "1")
	r := run(t, c, f)
	if r.Trades[0].Price != "100" || r.Summary.Net != "-0.2" || *r.Summary.WinRate != "0" || r.Summary.Return != "-0.0002" {
		t.Fatal(r)
	}
}
