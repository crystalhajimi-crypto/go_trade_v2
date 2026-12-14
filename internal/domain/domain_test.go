package domain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func dec(t *testing.T, s string) Decimal {
	t.Helper()
	d, e := ParseDecimal(s)
	if e != nil {
		t.Fatal(e)
	}
	return d
}
func TestDecimal(t *testing.T) {
	a, b := dec(t, "0.1"), dec(t, "0.2")
	for _, tc := range []struct {
		want string
		op   func() (Decimal, error)
	}{{"0.3", func() (Decimal, error) { return a.Add(b) }}, {"-0.1", func() (Decimal, error) { return a.Sub(b) }}, {"0.02", func() (Decimal, error) { return a.Mul(b) }}, {"0.33", func() (Decimal, error) { return a.Quo(dec(t, "0.3"), 2) }}, {"-0.13", func() (Decimal, error) { return dec(t, "-1").Quo(dec(t, "8"), 2) }}, {"0", func() (Decimal, error) { return a.Mul(dec(t, "0")) }}} {
		got, e := tc.op()
		if e != nil || got.String() != tc.want {
			t.Fatalf("got %s %v, want %s", got, e, tc.want)
		}
	}
	if c, e := a.Cmp(b); e != nil || c >= 0 {
		t.Fatal(c, e)
	}
	if _, e := (Decimal{}).Add(a); !errors.Is(e, ErrMissing) {
		t.Fatal(e)
	}
	if _, e := a.Quo(dec(t, "0"), 2); e == nil {
		t.Fatal("division by zero accepted")
	}
	if _, e := a.Quo(b, 65); e == nil {
		t.Fatal("invalid scale accepted")
	}
	if _, e := dec(t, strings.Repeat("9", 128)).Add(dec(t, "1")); e == nil {
		t.Fatal("overflow accepted")
	}
	if _, e := dec(t, "0."+strings.Repeat("0", 63)+"1").Mul(a); e == nil {
		t.Fatal("scale overflow accepted")
	}
	for _, s := range []string{"", "-", "1.", ".1", "1e2", "NaN", " 1", "+1", strings.Repeat("9", 129), "0." + strings.Repeat("0", 65)} {
		if _, e := ParseDecimal(s); e == nil {
			t.Errorf("accepted %q", s)
		}
	}
	for _, tc := range []struct {
		in, out string
		known   bool
	}{{"null", "null", false}, {"0", "\"0\"", true}, {"\"-000.000\"", "\"0\"", true}, {"9007199254740993.123456789", "\"9007199254740993.123456789\"", true}} {
		var d Decimal
		if e := json.Unmarshal([]byte(tc.in), &d); e != nil {
			t.Fatal(e)
		}
		b, e := json.Marshal(d)
		if e != nil || string(b) != tc.out || d.Known() != tc.known {
			t.Fatalf("%s => %s %v", tc.in, b, e)
		}
	}
	d := a
	if e := json.Unmarshal([]byte("true"), &d); e == nil || d != a {
		t.Fatal("invalid input mutated decimal")
	}
}
func TestQualityAndIdentity(t *testing.T) {
	if (DecimalObservation{Value: dec(t, "0"), Quality: QualityKnown}).Validate() != nil {
		t.Fatal("known zero invalid")
	}
	if (DecimalObservation{Quality: QualityMissing, Reason: "field absent"}).Validate() != nil {
		t.Fatal("missing invalid")
	}
	if (DecimalObservation{Value: dec(t, "0"), Quality: QualityMissing, Reason: "absent"}).Validate() == nil {
		t.Fatal("missing zero accepted")
	}
	if (DecimalObservation{Quality: QualityKnown}).Validate() == nil {
		t.Fatal("known unknown accepted")
	}
	if (DecimalObservation{Quality: QualityStale}).Validate() == nil {
		t.Fatal("reason missing")
	}
	a := InstrumentKey{Venue: "binance", Market: "spot", ContractType: "spot", Symbol: "BTCUSDT"}
	b := a
	b.Market = "futures"
	b.ContractType = "perpetual"
	if a.Validate() != nil || b.Validate() != nil || a == b || (InstrumentKey{}).Validate() == nil {
		t.Fatal("identity invalid")
	}
	if (SourceTraderKey{Source: "binance", ExternalID: "123"}).Validate() != nil || (SourceTraderKey{}).Validate() == nil {
		t.Fatal("source identity invalid")
	}
	if Side(Long).Valid() || PositionSide(Buy).Valid() || !Buy.Valid() || !Both.Valid() {
		t.Fatal("side semantics invalid")
	}
	if ErrorKind(fmt.Errorf("wrapped: %w", ErrRateLimited)) != "rate_limited" || ErrorKind(context.Canceled) != "canceled" || ErrorKind(context.DeadlineExceeded) != "timeout" {
		t.Fatal("error classification invalid")
	}
}
func TestTimeAndClock(t *testing.T) {
	var ts Timestamp
	if b, _ := json.Marshal(ts); string(b) != "null" {
		t.Fatal(string(b))
	}
	if e := json.Unmarshal([]byte(`"2026-12-13T01:00:00+01:00"`), &ts); e != nil {
		t.Fatal(e)
	}
	b, _ := json.Marshal(ts)
	if string(b) != `"2026-12-13T00:00:00Z"` {
		t.Fatal(string(b))
	}
	now, _ := ts.Time()
	later, _ := NewTimestamp(now.Add(time.Hour))
	early, _ := NewTimestamp(now.Add(-time.Hour))
	times := EvidenceTimes{EventTime: early, ObservedAt: ts, AvailableAt: later}
	if times.AvailableBy(now) || !times.AvailableBy(now.Add(time.Hour)) || (EvidenceTimes{}).AvailableBy(now) {
		t.Fatal("availability leaked")
	}
	times.AvailableAt = early
	if times.Validate() == nil || times.AvailableBy(now) {
		t.Fatal("invalid chronology accepted")
	}
	c, e := NewManualClock(now)
	if e != nil {
		t.Fatal(e)
	}
	if e = c.Advance(time.Second); e != nil || !c.Now().Equal(now.Add(time.Second)) {
		t.Fatal("clock advance failed", e)
	}
	if c.Advance(-time.Second) == nil {
		t.Fatal("clock rewound")
	}
	if _, e := NewManualClock(time.Time{}); e == nil {
		t.Fatal("zero time accepted")
	}
}
