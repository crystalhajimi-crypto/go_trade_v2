package market

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const flowMinutes = 60

// AggTrade is a public aggregate trade, not an individual execution or a
// trader's position direction. All quantities use exact base/quote decimals.
type AggTrade struct {
	ID         int64          `json:"id"`
	FirstID    int64          `json:"first_id"`
	LastID     int64          `json:"last_id"`
	Price      domain.Decimal `json:"price"`
	Quantity   domain.Decimal `json:"quantity"`
	BuyerMaker bool           `json:"buyer_maker"`
	TradeTime  time.Time      `json:"trade_time"`
	EventTime  time.Time      `json:"event_time"`
}
type FlowBucket struct {
	Start       time.Time      `json:"start"`
	AvailableAt time.Time      `json:"available_at"`
	Messages    uint64         `json:"aggregate_messages"`
	Buy         domain.Decimal `json:"buy_base"`
	Sell        domain.Decimal `json:"sell_base"`
	BuyQuote    domain.Decimal `json:"buy_quote"`
	SellQuote   domain.Decimal `json:"sell_quote"`
	Delta       domain.Decimal `json:"delta_base"`
}
type FlowView struct {
	Instrument   domain.InstrumentKey `json:"instrument"`
	Quality      domain.Quality       `json:"quality"`
	Reason       string               `json:"reason,omitempty"`
	Generation   uint64               `json:"generation"`
	Segment      uint64               `json:"segment"`
	SegmentStart domain.Timestamp     `json:"segment_start"`
	AvailableAt  domain.Timestamp     `json:"available_at"`
	ObservedAt   domain.Timestamp     `json:"observed_at"`
	Partial      bool                 `json:"partial"`
	Last         *AggTrade            `json:"last,omitempty"`
	CVD          domain.Decimal       `json:"observed_segment_cvd_base"`
	Buckets      []FlowBucket         `json:"observed_minute_buckets,omitempty"`
}
type flowCache struct {
	last         *AggTrade
	lastObserved time.Time
	available    time.Time
	start        time.Time
	segment      uint64
	cv           domain.Decimal
	buckets      [flowMinutes]FlowBucket
	reason       string
}

func l3ID(row any, key string) (int64, bool) {
	x, _ := lookup(row, key)
	n, ok := x.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := n.Int64()
	return i, err == nil && i >= 0
}
func parseAggTrade(row any, observed time.Time) (AggTrade, error) {
	a, ok := l3ID(row, "a")
	f, okf := l3ID(row, "f")
	l, okl := l3ID(row, "l")
	e, oke := atMS(row, "E")
	t, okt := atMS(row, "T")
	m, _ := lookup(row, "m")
	maker, okm := m.(bool)
	p, q := exact(row, "p"), exact(row, "q")
	if !ok || !okf || !okl || f > l || !oke || !okt || t.After(e) || e.After(observed) || !okm || !positive(p) || !positive(q) {
		return AggTrade{}, fmt.Errorf("invalid aggregate trade")
	}
	return AggTrade{ID: a, FirstID: f, LastID: l, Price: p, Quantity: q, BuyerMaker: maker, TradeTime: t, EventTime: e}, nil
}
func (f *flowCache) reset(reason string) {
	*f = flowCache{segment: f.segment, reason: reason}
}
func (f *flowCache) apply(a AggTrade, at time.Time) (accepted, gap bool) {
	if f.last != nil {
		if a.ID < f.last.ID {
			return false, false
		}
		if a.ID == f.last.ID {
			if a != *f.last {
				f.reset("conflicting_aggregate_id")
				return false, true
			}
			return false, false
		}
		if a.ID-f.last.ID != 1 || a.TradeTime.Before(f.last.TradeTime) || a.EventTime.Before(f.last.EventTime) || at.Before(f.available) {
			f.reset("aggregate_sequence_or_time_gap")
			gap = true
		}
	}
	zero, _ := domain.ParseDecimal("0")
	if f.last == nil {
		f.segment++
		f.start = a.TradeTime
		f.cv = zero
	}
	start := a.TradeTime.Truncate(time.Minute)
	i := int(start.Unix() / 60 % flowMinutes)
	b := f.buckets[i]
	if !b.Start.Equal(start) {
		b = FlowBucket{Start: start, Buy: zero, Sell: zero, BuyQuote: zero, SellQuote: zero, Delta: zero}
	}
	notional, err := a.Price.Mul(a.Quantity)
	if err == nil {
		if a.BuyerMaker {
			b.Sell, err = b.Sell.Add(a.Quantity)
			if err == nil {
				b.SellQuote, err = b.SellQuote.Add(notional)
			}
			if err == nil {
				f.cv, err = f.cv.Sub(a.Quantity)
			}
		} else {
			b.Buy, err = b.Buy.Add(a.Quantity)
			if err == nil {
				b.BuyQuote, err = b.BuyQuote.Add(notional)
			}
			if err == nil {
				f.cv, err = f.cv.Add(a.Quantity)
			}
		}
	}
	if err == nil {
		b.Delta, err = b.Buy.Sub(b.Sell)
	}
	if err != nil || b.Messages == ^uint64(0) {
		f.reset("decimal_or_counter_capacity")
		return false, true
	}
	b.Messages++
	b.AvailableAt = at
	f.buckets[i] = b
	f.last = &a
	f.available = at
	f.reason = ""
	return true, gap
}
func (f *flowCache) view(key domain.InstrumentKey, asOf time.Time, generation uint64) FlowView {
	v := FlowView{Instrument: key, Quality: domain.QualityUnknown, Reason: f.reason, Generation: generation, Segment: f.segment, Partial: true}
	if f.last == nil {
		return v
	}
	if asOf.Before(f.available) || asOf.Before(f.last.EventTime) {
		v.Reason = "not_available_as_of"
		return v
	}
	if asOf.Sub(f.last.TradeTime) > 10*time.Second {
		v.Quality = domain.QualityStale
		v.Reason = "trade_stale"
		return v
	}
	v.Quality = domain.QualityKnown
	v.SegmentStart = timestamp(f.start)
	v.AvailableAt = timestamp(f.available)
	v.ObservedAt = timestamp(f.lastObserved)
	a := *f.last
	v.Last = &a
	v.CVD = f.cv
	end := asOf.Truncate(time.Minute)
	for i := flowMinutes - 1; i >= 0; i-- {
		start := end.Add(-time.Duration(i) * time.Minute)
		b := f.buckets[int(start.Unix()/60%flowMinutes)]
		if b.Start.Equal(start) && !b.AvailableAt.After(asOf) {
			v.Buckets = append(v.Buckets, b)
		}
	}
	return v
}
